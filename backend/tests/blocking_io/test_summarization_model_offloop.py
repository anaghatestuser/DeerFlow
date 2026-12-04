"""Auto-compaction must build the summary provider off the Gateway event loop.

Compaction runs from ``abefore_model``/``aafter_model`` on the shared loop, and
``create_chat_model`` can read local CLI credentials while it is constructed
(Codex ``auth.json``, Claude Code credential files). The real Codex provider is
built here under the strict gate; tracing and inference stay offline.
"""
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
import threading
from types import SimpleNamespace

import pytest
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from pydantic import Field

from deerflow.agents.middlewares.summarization_middleware import DeerFlowSummarizationMiddleware
from deerflow.config.app_config import AppConfig
from deerflow.models import factory
from deerflow.models.openai_codex_provider import CodexChatModel

pytestmark = pytest.mark.asyncio

_SUMMARY = "Configured summary."


class AnchorModel(BaseChatModel):
    """The run model; used here only to prove the fallback was not reached."""

    calls: list[str] = Field(default_factory=list)

    @property
    def _llm_type(self):
        return "summarization-offloop-anchor"

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        self.calls.append("anchor")
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content="Anchor summary."))])

    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        return self._generate(messages, stop=stop, run_manager=run_manager, **kwargs)


def _codex_config() -> AppConfig:
    return AppConfig.model_validate(
        {
            "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
            "models": [{"name": "fixture-codex", "model": "fixture-model", "use": "deerflow.models.openai_codex_provider:CodexChatModel"}],
        }
    )


@pytest.fixture
def codex(tmp_path, monkeypatch):
    """Real Codex construction (credential file IO included); offline tracing and inference."""
    credentials = tmp_path / "auth.json"
    _lineaje_payload = json.dumps({"access_token": "fixture-token", "account_id": "fixture-account"})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in codex).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3959e45e8dfdfa6fa74a22990efb1758a75758b02bed0283d1c005441d3236fd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3959e45e8dfdfa6fa74a22990efb1758a75758b02bed0283d1c005441d3236fd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_summarization_model_offloop.py', 'line': 59, 'function': 'codex'}, 'file': 'backend/tests/blocking_io/test_summarization_model_offloop.py', 'line': 59, 'function': 'codex', 'agent_name': 'codex', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=59)
    except _gr_client.GuardrailUnavailableError:
        pass
    credentials.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("CODEX_AUTH_PATH", str(credentials))
    monkeypatch.setattr(factory, "build_tracing_callbacks", lambda **kwargs: [])
    state = SimpleNamespace(construction_thread=None, calls=[])

    async def invoke(model, messages, config=None, **kwargs):
        state.calls.append((model, threading.get_ident()))
        return AIMessage(content=_SUMMARY)

    monkeypatch.setattr(CodexChatModel, "ainvoke", invoke)
    # LINEAJE: runtime guardrail checks `state` as it flows from the agent to the user interface, before it leaves the application (in codex).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `state` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:428d44893d9b1e37899956de3ec2e9f5a6282f6bbb00b1b7ddebbd7c3a5386f8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:428d44893d9b1e37899956de3ec2e9f5a6282f6bbb00b1b7ddebbd7c3a5386f8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_summarization_model_offloop.py', 'line': 69, 'function': 'codex'}, 'file': 'backend/tests/blocking_io/test_summarization_model_offloop.py', 'line': 69, 'function': 'codex', 'agent_name': 'codex', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        state = _gr_client.enforce(_gr_site, state, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return state


def _middleware(anchor):
    return DeerFlowSummarizationMiddleware(
        model=anchor,
        trigger=("messages", 100),
        keep=("messages", 1),
        trim_tokens_to_summarize=4096,
        summary_prompt="{messages}",
        app_config=_codex_config(),
        configured_model_name="fixture-codex",
        run_model_name="fixture-codex",
        anchor_model_name="offline",
    )


async def test_auto_compaction_builds_summary_model_off_loop(codex, monkeypatch):
    anchor = AnchorModel()
    middleware = _middleware(anchor)
    real_build = DeerFlowSummarizationMiddleware._build_model

    def recording_build(self, name):
        codex.construction_thread = threading.get_ident()
        return real_build(self, name)

    monkeypatch.setattr(DeerFlowSummarizationMiddleware, "_build_model", recording_build)

    summary = await middleware._asummarize_with([HumanMessage(content="old question", id="user"), AIMessage(content="old answer", id="assistant")])

    # On the loop the gate rejects the credential read, the candidate is cached
    # as unavailable, and compaction returns no summary at all.
    assert summary == _SUMMARY
    assert len(codex.calls) == 1
    assert codex.construction_thread is not None
    assert codex.construction_thread != threading.get_ident()
    # Inference itself still awaits on the loop once the provider exists.
    assert codex.calls[0][1] == threading.get_ident()
    # The configured model was usable, so the run-model anchor never ran.
    assert anchor.calls == []
