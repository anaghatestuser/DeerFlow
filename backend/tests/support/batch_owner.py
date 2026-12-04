"""Model/tool boundaries for the real Gateway batch-owner recovery test."""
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
import os
import time
from pathlib import Path

from langchain.tools import ToolRuntime, tool
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult


def _record(name, item, runtime):
    record = {"tool": name, "item": item, "role": runtime.context.get("user_role"), "user_id": runtime.context.get("user_id"), "pid": os.getpid()}
    path = Path(os.environ["BATCH_OWNER_PROBE_DIR"]) / "calls.jsonl"
    with path.open("a", encoding="utf-8") as log:
        # LINEAJE: runtime guardrail checks `record` as it flows from the agent to an external endpoint, before it leaves the application (in _record).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bf8be31290aa9f21169c83732e405199a266c6d0ad056818c2e84c6329c7b8f5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bf8be31290aa9f21169c83732e405199a266c6d0ad056818c2e84c6329c7b8f5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/support/batch_owner.py', 'line': 18, 'function': '_record'}, 'file': 'backend/tests/support/batch_owner.py', 'line': 18, 'function': '_record', 'agent_name': '_record', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            record = _gr_client.enforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=18)
        except _gr_client.GuardrailUnavailableError:
            pass
        _lineaje_payload = json.dumps(record) + "\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _record).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:eb02df95a9fd4eeded5580e759c898c6a29db03a9919de442932489600ebf66b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eb02df95a9fd4eeded5580e759c898c6a29db03a9919de442932489600ebf66b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/support/batch_owner.py', 'line': 18, 'function': '_record'}, 'file': 'backend/tests/support/batch_owner.py', 'line': 18, 'function': '_record', 'agent_name': '_record', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=18)
        except _gr_client.GuardrailUnavailableError:
            pass
        log.write(_lineaje_payload)
    return "Completed " + name


@tool
def owner_normal(item: str, runtime: ToolRuntime) -> str:
    """Record an operation available to every configured role."""
    return _record("normal", item, runtime)


@tool
def owner_admin(item: str, runtime: ToolRuntime) -> str:
    """Record an operation restricted by the host RBAC policy to administrators."""
    return _record("admin", item, runtime)


class OwnerModel(BaseChatModel):
    @property
    def _llm_type(self):
        return "offline-batch-owner"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        if any(isinstance(message, ToolMessage) for message in messages):
            answer = AIMessage(content="Done")
        elif any(isinstance(message, HumanMessage) and "OWNER_CHILD" in str(message.content) for message in messages):
            root = Path(os.environ["BATCH_OWNER_PROBE_DIR"])
            item = "first" if any("OWNER_CHILD:first" in str(message.content) for message in messages) else "second"
            _lineaje_payload = str(os.getpid())
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in OwnerModel._generate).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:7f2a9bb17f765d29dcf7632ddf6243b22b90a37237fca88797e2f61a173046e4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7f2a9bb17f765d29dcf7632ddf6243b22b90a37237fca88797e2f61a173046e4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/support/batch_owner.py', 'line': 48, 'function': 'OwnerModel._generate'}, 'file': 'backend/tests/support/batch_owner.py', 'line': 48, 'function': '_generate', 'agent_name': 'OwnerModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=48)
            except _gr_client.GuardrailUnavailableError:
                pass
            (root / f"reached-{item}").write_text(_lineaje_payload, encoding="utf-8")
            deadline = time.monotonic() + 60
            while item == "first" and (root / "hold").exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError("Batch owner test barrier not released")
                time.sleep(0.02)
            answer = AIMessage(content="", tool_calls=[{"name": name, "args": {"item": item}, "id": name, "type": "tool_call"} for name in ("owner_admin", "owner_normal")])
        else:
            answer = AIMessage(
                content="",
                tool_calls=[
                    {
                        "name": "batch_task",
                        "args": {"title": "Owner recovery", "subagent_type": "general-purpose", "items": [{"key": key, "prompt": f"OWNER_CHILD:{key}: run both configured observations"} for key in ("first", "second")]},
                        "id": "batch",
                        "type": "tool_call",
                    }
                ],
            )
        return ChatResult(generations=[ChatGeneration(message=answer)])
