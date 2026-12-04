"""Test-only Gateway entrypoint: real host, deterministic model and fault barriers.

Never deployed or imported by production. Barriers only delay real calls; they do
not replace auth, AgentRuns, run admission, checkpointing, Redis or workflow storage.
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


import asyncio
import json
import os
from pathlib import Path

from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.outputs import ChatGeneration, ChatResult

EVIDENCE = "immutable acceptance evidence\n版本一\n"


class AcceptanceModel(BaseChatModel):
    @property
    def _llm_type(self):
        return "workflow-acceptance-synthetic"

    def bind_tools(self, tools, **kwargs):
        return self

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        human = next(m for m in reversed(messages) if isinstance(m, HumanMessage))
        if "HOLD_MODEL" in str(human.content):
            import time

            while (Path(os.environ["WORKFLOW_FAULT_DIR"]) / "hold_model").exists():
                time.sleep(0.02)
        if "CREATE_EVIDENCE" in str(human.content) and not any(isinstance(m, ToolMessage) for m in messages):
            answer = AIMessage(content="", tool_calls=[{"name": "write_file", "args": {"path": "/mnt/user-data/outputs/evidence.txt", "content": EVIDENCE}, "id": "evidence-write", "type": "tool_call"}])
        elif "CREATE_EVIDENCE" in str(human.content) and not any(isinstance(m, ToolMessage) and m.name == "present_files" for m in messages):
            answer = AIMessage(content="", tool_calls=[{"name": "present_files", "args": {"filepaths": ["/mnt/user-data/outputs/evidence.txt"]}, "id": "evidence-present", "type": "tool_call"}])
        else:
            content = str(human.content)
            if "--- BEGIN USER INPUT ---\n" in content:
                content = content.split("--- BEGIN USER INPUT ---\n", 1)[1].split("\n--- END USER INPUT ---", 1)[0]
            _lineaje_payload = {"echo": content}
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in AcceptanceModel._generate).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:97b3b5b383f1d1c1cec491c68355d7b4c0b0febbec30eaece64b30f9ac2dbbc5'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:97b3b5b383f1d1c1cec491c68355d7b4c0b0febbec30eaece64b30f9ac2dbbc5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/support/workflow_gateway.py', 'line': 42, 'function': 'AcceptanceModel._generate'}, 'file': 'backend/tests/support/workflow_gateway.py', 'line': 42, 'function': '_generate', 'agent_name': 'AcceptanceModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=42)
            except _gr_client.GuardrailUnavailableError:
                pass
            answer = AIMessage(content=json.dumps(_lineaje_payload))
        return ChatResult(generations=[ChatGeneration(message=answer)])


async def barrier(boundary, record=None):
    root = Path(os.environ["WORKFLOW_FAULT_DIR"])

    def armed():
        arm = root / "arm.json"
        if not arm.exists():
            return False
        data = json.loads(arm.read_text())
        if data["boundary"] != boundary:
            return False
        arm.unlink()
        _lineaje_payload = json.dumps({"boundary": boundary, "run_id": record.get("id") if record else None})
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in AcceptanceModel.armed).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ba3991b0f6dff0daaf4c2d524af734bbbe5e6bcb45b301e0af1229f18cc73c13'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ba3991b0f6dff0daaf4c2d524af734bbbe5e6bcb45b301e0af1229f18cc73c13', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/support/workflow_gateway.py', 'line': 57, 'function': 'barrier.armed'}, 'file': 'backend/tests/support/workflow_gateway.py', 'line': 57, 'function': 'armed', 'agent_name': 'AcceptanceModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=57)
        except _gr_client.GuardrailUnavailableError:
            pass
        (root / "reached.json").write_text(_lineaje_payload)
        return True

    if await asyncio.to_thread(armed):
        while not await asyncio.to_thread((root / "release").exists):
            await asyncio.sleep(0.02)


def install_barriers():
    from deerflow_extension_workflows.postgres import PostgresStore

    from app.gateway.extension_agent_runs import _BoundAgentRuns

    original_put = PostgresStore.put

    def put(self, owner, record):
        if any(s["status"] == "completed" for s in record["steps"]):
            asyncio.run(barrier("result_before", record))
        result = original_put(self, owner, record)
        boundary = None
        if any(s["status"] == "completed" for s in record["steps"]):
            boundary = "result"
        if any(c["status"] == "approved" for c in record["checkpoints"]):
            boundary = "approval"
        if record["status"] == "cancelling":
            boundary = "cancelling"
        if boundary:
            asyncio.run(barrier(boundary, record))
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in AcceptanceModel.put).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1e82aa5148a2bd1e99c52b6191ec91fe3e592817b6ab27516a5b33f83e5b8b21'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1e82aa5148a2bd1e99c52b6191ec91fe3e592817b6ab27516a5b33f83e5b8b21', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/workflow_gateway.py', 'line': 85, 'function': 'install_barriers.put'}, 'file': 'backend/tests/support/workflow_gateway.py', 'line': 85, 'function': 'put', 'agent_name': 'AcceptanceModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    PostgresStore.put = put
    original_capture = PostgresStore.capture_artifact

    def capture(self, *args, **kwargs):
        asyncio.run(barrier("capture"))
        try:
            return original_capture(self, *args, **kwargs)
        except Exception as exc:
            (Path(os.environ["WORKFLOW_FAULT_DIR"]) / "capture_error").write_text(type(exc).__name__)
            raise

    PostgresStore.capture_artifact = capture
    original_start = _BoundAgentRuns.start

    async def start(self, **kwargs):
        await barrier("before_admission")
        try:
            result = await original_start(self, **kwargs)
        except Exception as exc:
            await asyncio.to_thread((Path(os.environ["WORKFLOW_FAULT_DIR"]) / "admission_error").write_text, type(exc).__name__)
            raise
        await barrier("admission")
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in AcceptanceModel.start).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6d399cda452085ea64ce538b1e35b970bc9679146f7fc4c5a471b00a69aa0c5f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6d399cda452085ea64ce538b1e35b970bc9679146f7fc4c5a471b00a69aa0c5f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/workflow_gateway.py', 'line': 109, 'function': 'install_barriers.start'}, 'file': 'backend/tests/support/workflow_gateway.py', 'line': 109, 'function': 'start', 'agent_name': 'AcceptanceModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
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

    _BoundAgentRuns.start = start


if __name__ == "__main__":
    import sys

    import uvicorn

    install_barriers()
    uvicorn.run("app.gateway.app:app", host="127.0.0.1", port=int(sys.argv[1]), log_level="warning")
