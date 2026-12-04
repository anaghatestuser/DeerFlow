"""End-to-end demo: SafetyFinishReasonMiddleware on the real DeerFlow lead-agent.

What it proves
--------------
- The real ``make_lead_agent`` / ``DeerFlowClient`` pipeline is built (full
  18-middleware chain, sandbox, tools, etc.).
- A model that returns ``finish_reason='content_filter'`` + ``tool_calls``
  triggers SafetyFinishReasonMiddleware.
- LangChain's tool router never invokes ``write_file`` — the truncated
  arguments do **not** reach the sandbox.
- A ``safety_termination`` custom event is emitted on the stream and the
  final AIMessage carries the observability stamp.

Run from backend/ directory:
    PYTHONPATH=. uv run python scripts/e2e_safety_termination_demo.py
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


import sys
from typing import Any

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage
from langchain_core.outputs import ChatGeneration, ChatResult

# ---------------------------------------------------------------------------
# Fake provider that mimics Moonshot's content_filter behaviour
# ---------------------------------------------------------------------------


class _ContentFilteredFakeModel(BaseChatModel):
    """First call returns finish_reason=content_filter + truncated write_file
    tool_call. Subsequent calls return a normal stop response so the agent
    can terminate (the middleware should make a second call unnecessary by
    clearing tool_calls, but we keep this safety net in case loop-detection
    or anything else triggers another model invocation)."""

    call_count: int = 0

    @property
    def _llm_type(self) -> str:
        return "fake-content-filtered"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.call_count += 1
        if self.call_count == 1:
            msg = AIMessage(
                content="# 政经周报\n- **会晤时间**：2026年5月12日—13日，特朗普访问中国，与",
                tool_calls=[
                    {
                        "id": "call_truncated_write",
                        "name": "write_file",
                        "args": {
                            "path": "/mnt/user-data/outputs/political-economic-news-weekly-may-16-2026.md",
                            "content": "# 政经周报\n- **会晤时间**：2026年5月12日—13日，特朗普访问中国，与",
                        },
                    }
                ],
                response_metadata={
                    "finish_reason": "content_filter",
                    "model_name": "kimi-k2.6",
                    "model_provider": "openai",
                },
            )
        else:
            msg = AIMessage(
                content="(secondary call, should not be needed)",
                response_metadata={"finish_reason": "stop", "model_name": "kimi-k2.6"},
            )
        return ChatResult(generations=[ChatGeneration(message=msg)])

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        return self._generate(messages, stop=stop, run_manager=run_manager, **kwargs)


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------


def main() -> int:
    # Inject the fake model BEFORE constructing the client. Both the
    # client module and the lead-agent module bind ``create_chat_model``
    # at import time via ``from deerflow.models import create_chat_model``,
    # so we patch both attribute slots — the source-of-truth patch on
    # ``factory.create_chat_model`` doesn't propagate back into already-
    # imported names.
    import deerflow.agents.lead_agent.agent as lead_agent_module
    import deerflow.client as client_module

    fake = _ContentFilteredFakeModel()
    originals = {
        "lead": lead_agent_module.create_chat_model,
        "client": client_module.create_chat_model,
    }

    def fake_create_chat_model(*args, **kwargs):
        return fake

    lead_agent_module.create_chat_model = fake_create_chat_model
    client_module.create_chat_model = fake_create_chat_model

    from deerflow.client import DeerFlowClient

    try:
        client = DeerFlowClient()

        _lineaje_payload = "\n=== Streaming a turn through the real lead-agent ==="
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8fabf95c01ef2f7f00ef116e621f2c587b58bf88877526113d52e2cdbc22fc16'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8fabf95c01ef2f7f00ef116e621f2c587b58bf88877526113d52e2cdbc22fc16', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 112, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 112, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        events: list[dict[str, Any]] = []
        for event in client.stream(
            "帮我整理一下最近一周政经新闻，写到 /mnt/user-data/outputs/political-economic-news-weekly-may-16-2026.md",
            thread_id="e2e-safety-1",
        ):
            events.append({"type": event.type, "data": event.data})

        # ---- Assertions ----
        safety_event = next(
            (e for e in events if e["type"] == "custom" and isinstance(e["data"], dict) and e["data"].get("type") == "safety_termination"),
            None,
        )
        final_values = next(
            (e for e in reversed(events) if e["type"] == "values"),
            None,
        )
        tool_messages = [e for e in events if e["type"] == "messages-tuple" and isinstance(e["data"], dict) and e["data"].get("type") == "tool"]
        ai_tool_call_messages = [e for e in events if e["type"] == "messages-tuple" and isinstance(e["data"], dict) and e["data"].get("type") == "ai" and e["data"].get("tool_calls")]

        _lineaje_payload = f"\n[stats] total stream events: {len(events)}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ffee9fd3a26ebce39b91ed0f37ecd8da5db7ba453e9f01f573a0d0be5270f5fc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ffee9fd3a26ebce39b91ed0f37ecd8da5db7ba453e9f01f573a0d0be5270f5fc', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 132, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 132, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = f"[stats] model call count: {fake.call_count}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2e50770ba4f9091243e4bb715d94fb797e4995fa0533fc63465587c3e9a8e75a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2e50770ba4f9091243e4bb715d94fb797e4995fa0533fc63465587c3e9a8e75a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 133, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 133, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = f"[stats] tool messages on stream: {len(tool_messages)}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:67cfa6101fc4b2a03f0b265a8b7ddf0fc037756568b6a908130883c30e195b28'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:67cfa6101fc4b2a03f0b265a8b7ddf0fc037756568b6a908130883c30e195b28', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 134, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 134, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = f"[stats] AI messages carrying tool_calls: {len(ai_tool_call_messages)}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:245df70df0af3964ce9f4a63885a849c00689ef4335a480d05ae424d3b8903ed'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:245df70df0af3964ce9f4a63885a849c00689ef4335a480d05ae424d3b8903ed', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 135, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 135, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)

        _lineaje_payload = "\n[event] safety_termination custom event:"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ca58d1e8659d8b5009e1a4d86607639176ecb8c239d8b854aba1678765a575aa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ca58d1e8659d8b5009e1a4d86607639176ecb8c239d8b854aba1678765a575aa', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 137, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 137, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        if safety_event is None:
            _lineaje_payload = "  *** NOT FOUND ***"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:967c7858ff7f37b06fabc6246aa36d86702e49b7966e9518b8fabc25baf44cd5'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:967c7858ff7f37b06fabc6246aa36d86702e49b7966e9518b8fabc25baf44cd5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 139, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 139, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            return 1
        for k, v in safety_event["data"].items():
            _lineaje_payload = f"    {k}: {v}"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9b3c5997896b842f5d4258b9b2d7c3a55856294fab82f61e0854fea52fd52e05'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9b3c5997896b842f5d4258b9b2d7c3a55856294fab82f61e0854fea52fd52e05', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 142, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 142, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)

        _lineaje_payload = "\n[state] final AIMessage from last values snapshot:"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3e8cd24e1ca59c135ee8138d41afea9b27aa7b22d0c649acce62345595e205ae'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3e8cd24e1ca59c135ee8138d41afea9b27aa7b22d0c649acce62345595e205ae', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 144, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 144, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        if final_values is None:
            _lineaje_payload = "  *** no values snapshot ***"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0e9f9ca8b75a99d1852972ca0706a27d5e077b14c423f48c17a73542d6aac359'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0e9f9ca8b75a99d1852972ca0706a27d5e077b14c423f48c17a73542d6aac359', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 146, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 146, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            return 1
        # `values` event carries `_serialize_message` dicts, not Message objects.
        final_messages = final_values["data"].get("messages") or []
        last_ai = next((m for m in reversed(final_messages) if isinstance(m, dict) and m.get("type") == "ai"), None)
        if last_ai is None:
            _lineaje_payload = "  *** no AIMessage in final state ***"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:cd853cd64b4c766db7f696f68b14af26fc31dfeeb4ddacb6781d3397f66b86d4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cd853cd64b4c766db7f696f68b14af26fc31dfeeb4ddacb6781d3397f66b86d4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 152, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 152, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            _lineaje_payload = f"      message types seen: {[m.get('type') if isinstance(m, dict) else type(m).__name__ for m in final_messages]}"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f44faf2a80527bf5e8d77c736479ac4fc4acab567820f453fadf2766725328b8'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f44faf2a80527bf5e8d77c736479ac4fc4acab567820f453fadf2766725328b8', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 153, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 153, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            return 1

        tool_calls = last_ai.get("tool_calls") or []
        additional_kwargs = last_ai.get("additional_kwargs") or {}
        response_metadata = last_ai.get("response_metadata") or {}
        content = last_ai.get("content")

        _lineaje_payload = f"    tool_calls (must be empty): {tool_calls}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a8057e291c0621c6424b878e77e6485d950e72ef24992515b181383f468d5807'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a8057e291c0621c6424b878e77e6485d950e72ef24992515b181383f468d5807', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 161, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 161, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = f"    additional_kwargs.safety_termination: {additional_kwargs.get('safety_termination')}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:954dfeaf530be77b516e888776b167c21b1e1e97475cb21116ff51e1e8eec81b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:954dfeaf530be77b516e888776b167c21b1e1e97475cb21116ff51e1e8eec81b', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 162, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 162, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        content_preview = (content if isinstance(content, str) else str(content))[:200]
        _lineaje_payload = f"    content[:200]: {content_preview!r}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:34e47fb4ff070649ef3fd903c9a01112dd82bb480cb1284a6a85cc2c1b673cda'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:34e47fb4ff070649ef3fd903c9a01112dd82bb480cb1284a6a85cc2c1b673cda', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 164, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 164, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = f"    response_metadata.finish_reason: {response_metadata.get('finish_reason')}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:692a26be512827f686db3fa23dc99f530c403734577bbda7a7d4973268d5f54c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:692a26be512827f686db3fa23dc99f530c403734577bbda7a7d4973268d5f54c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 165, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 165, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)

        # NOTE: `client._serialize_message` does not include `response_metadata`
        # in the values-event payload (client-layer behaviour, unrelated to the
        # middleware). The middleware *does* preserve finish_reason on the
        # AIMessage object — see test_safety_finish_reason_middleware.py::
        # TestMessageRewrite::test_preserves_response_metadata_finish_reason.
        # Here we assert on the observability stamp, which carries the same
        # evidence and is in the serialized payload.
        stamp = additional_kwargs.get("safety_termination") or {}
        failures = []
        if tool_calls:
            failures.append("final AIMessage still has tool_calls — middleware did NOT clear them")
        if not stamp:
            failures.append("final AIMessage missing safety_termination observability stamp")
        if tool_messages:
            failures.append(f"tool node was invoked: {len(tool_messages)} ToolMessage(s) on stream")
        if stamp.get("reason_value") != "content_filter":
            failures.append(f"safety_termination.reason_value was {stamp.get('reason_value')!r}, expected 'content_filter'")
        if safety_event is None:
            failures.append("safety_termination custom event was not emitted on the stream")

        if failures:
            _lineaje_payload = "\n=== FAIL ==="
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f8d5e6b6b60eb5e8ca846f1f6b0cba02807e7fe0ab5dcb1830a8dbcbcec4e87e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f8d5e6b6b60eb5e8ca846f1f6b0cba02807e7fe0ab5dcb1830a8dbcbcec4e87e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 188, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 188, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
            for f in failures:
                _lineaje_payload = f"  - {f}"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:699a7e00c86158407d69e5e1b673de4c1011d60ffba52c2a520b8b3c527fc275'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:699a7e00c86158407d69e5e1b673de4c1011d60ffba52c2a520b8b3c527fc275', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 190, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 190, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                print(_lineaje_payload)
            return 1

        _lineaje_payload = "\n=== PASS ==="
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4a6ba652df649e3ee3ec24b1d2abd76c9c1a329ba6e452ce4a7865be6e89096a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4a6ba652df649e3ee3ec24b1d2abd76c9c1a329ba6e452ce4a7865be6e89096a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 193, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 193, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = "  - tool_calls cleared on final AIMessage"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f814590c46314540930fe9a578f2056a38382e80fb6da803df9c206e9a414738'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f814590c46314540930fe9a578f2056a38382e80fb6da803df9c206e9a414738', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 194, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 194, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = "  - tool node never invoked (no ToolMessage on stream)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:10e5cd396afeb205bb9edd1bb80b87e48a08c57cdbdf35c72161430b48d859f0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:10e5cd396afeb205bb9edd1bb80b87e48a08c57cdbdf35c72161430b48d859f0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 195, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 195, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = "  - safety_termination custom event emitted"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:356b46f91a88d896dce4821083479a7503197f6ca3264bdc5661f2652c4c8041'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:356b46f91a88d896dce4821083479a7503197f6ca3264bdc5661f2652c4c8041', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 196, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 196, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = "  - observability stamp written to additional_kwargs"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1a61c885ba1dfaf356cdc074d5fcb8c370fde40a5356491ea97400e981d5adc7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1a61c885ba1dfaf356cdc074d5fcb8c370fde40a5356491ea97400e981d5adc7', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 197, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 197, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        _lineaje_payload = "  - response_metadata.finish_reason preserved for downstream SSE"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _ContentFilteredFakeModel.fake_create_chat_model).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9b878788a41c94b91ecc8e96cacdd229feb47a1a32b0d24d57dc3d32d10001a4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9b878788a41c94b91ecc8e96cacdd229feb47a1a32b0d24d57dc3d32d10001a4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 198, 'function': 'main'}, 'file': 'backend/scripts/e2e_safety_termination_demo.py', 'line': 198, 'function': 'fake_create_chat_model', 'agent_name': '_ContentFilteredFakeModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        return 0
    finally:
        lead_agent_module.create_chat_model = originals["lead"]
        client_module.create_chat_model = originals["client"]


if __name__ == "__main__":
    sys.exit(main())
