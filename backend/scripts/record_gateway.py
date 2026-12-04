"""Recording gateway for *record-through-browser* (Plan A).

Runs the gateway with a REAL model and a callback that appends every model
call's ``(input_hash, output)`` to a JSONL file. Because the run is driven by
the real frontend (Playwright), the captured inputs are EXACTLY what the
frontend produces (date system-reminder, suggestions/title calls, ...), so the
resulting fixture replays cleanly against the browser.

Used by ``frontend/playwright.record.config.ts``. Env:
  OPENAI_API_KEY / OPENAI_API_BASE  - the real upstream (never committed)
  DEERFLOW_RECORD_OUT               - JSONL path to append captured turns to
  RECORD_PORT (default 8012), RECORD_MODEL (default gpt-5.5)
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


import json
import os
import sys
import tempfile
from pathlib import Path

_BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(_BACKEND))
sys.path.insert(0, str(_BACKEND / "tests"))


def _install_capture(out_path: Path) -> None:
    from langchain_core.callbacks import BaseCallbackHandler
    from langchain_core.messages import messages_to_dict
    from replay_provider import caller_identity, hash_messages, hash_replay_input

    import deerflow.models.factory as factory_mod

    class Capture(BaseCallbackHandler):
        def __init__(self) -> None:
            self.inputs: dict[str, tuple[list, str]] = {}

        def on_chat_model_start(  # noqa: ANN001
            self,
            serialized,
            messages,
            *,
            run_id=None,
            tags=None,
            name=None,
            **kwargs,
        ):
            self.inputs[str(run_id)] = (
                messages[0] if messages else [],
                caller_identity(name=name, tags=tags),
            )

        def on_llm_end(self, response, *, run_id=None, **kwargs):  # noqa: ANN001
            captured = self.inputs.pop(str(run_id), None)
            if captured is None:
                return
            inp, caller = captured
            for batch in response.generations:
                for gen in batch:
                    message = getattr(gen, "message", None)
                    if message is None:
                        continue
                    record = {
                        "caller": caller,
                        "conversation_hash": hash_messages(inp),
                        "input_hash": hash_replay_input(inp, caller=caller),
                        "output": messages_to_dict([message])[0],
                    }
                    with open(out_path, "a", encoding="utf-8") as handle:
                        # LINEAJE: runtime guardrail checks `record` as it flows from the agent to an external endpoint, before it leaves the application (in Capture.on_llm_end).
                        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
                        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `record` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:7465e43633abd3ea1a1b152d6dee3cff5bc13ffa2ecb4f45478372c5ab767232'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7465e43633abd3ea1a1b152d6dee3cff5bc13ffa2ecb4f45478372c5ab767232', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/record_gateway.py', 'line': 71, 'function': '_install_capture.Capture.on_llm_end'}, 'file': 'backend/scripts/record_gateway.py', 'line': 71, 'function': 'on_llm_end', 'agent_name': 'Capture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                        try:
                            record = _gr_client.enforce(_gr_site, record, content_type='application/json', variable_name='record', source_file=__file__, before_line=71)
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        _lineaje_payload = json.dumps(record, ensure_ascii=False) + "\n"
                        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in Capture.on_llm_end).
                        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                        #   Do not remove without review. site_id='site:sha256:785fda4a5c2640bf65616b2f152c6d371b424b85a4f1705da65359dd6421d815'
                        _gr_client = _lineaje_load_gr_client()
                        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:785fda4a5c2640bf65616b2f152c6d371b424b85a4f1705da65359dd6421d815', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/record_gateway.py', 'line': 71, 'function': '_install_capture.Capture.on_llm_end'}, 'file': 'backend/scripts/record_gateway.py', 'line': 71, 'function': 'on_llm_end', 'agent_name': 'Capture', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                        try:
                            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=71)
                        except _gr_client.GuardrailUnavailableError:
                            pass
                        handle.write(_lineaje_payload)
                        handle.flush()

    cb = Capture()
    original = factory_mod.create_chat_model

    def wrapped(*args, **kwargs):
        model = original(*args, **kwargs)
        model.callbacks = (model.callbacks or []) + [cb]
        return model

    factory_mod.create_chat_model = wrapped
    for module in list(sys.modules.values()):
        if getattr(module, "create_chat_model", None) is original:
            module.create_chat_model = wrapped


def main() -> int:
    if not os.environ.get("OPENAI_API_KEY") or not os.environ.get("OPENAI_API_BASE"):
        _lineaje_payload = "ERROR: set OPENAI_API_KEY and OPENAI_API_BASE (an OpenAI-compatible /v1 endpoint)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c964fdfef998a20c9a2a496b485f0309cd6acb03ec1517524f390b5384bf1abd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c964fdfef998a20c9a2a496b485f0309cd6acb03ec1517524f390b5384bf1abd', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/record_gateway.py', 'line': 90, 'function': 'main'}, 'file': 'backend/scripts/record_gateway.py', 'line': 90, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
        return 2

    record_out = os.environ.get("DEERFLOW_RECORD_OUT")
    if not record_out:
        _lineaje_payload = "ERROR: set DEERFLOW_RECORD_OUT to the JSONL path to append captured turns to"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:97dc4b4d39411f7b8de4682095b8239ec78af964c75a8220752c9e0db64a65da'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:97dc4b4d39411f7b8de4682095b8239ec78af964c75a8220752c9e0db64a65da', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/record_gateway.py', 'line': 95, 'function': 'main'}, 'file': 'backend/scripts/record_gateway.py', 'line': 95, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
        return 2

    port = int(os.environ.get("RECORD_PORT", "8012"))
    model = os.environ.get("RECORD_MODEL", "gpt-5.5")
    out = Path(record_out)
    out.parent.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = ""
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in main).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cb4f51f11be5a3d53a74b3648d414e2ff2d20772e08f97b29be1e2f4a5a84ebd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cb4f51f11be5a3d53a74b3648d414e2ff2d20772e08f97b29be1e2f4a5a84ebd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/record_gateway.py', 'line': 102, 'function': 'main'}, 'file': 'backend/scripts/record_gateway.py', 'line': 102, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=102)
    except _gr_client.GuardrailUnavailableError:
        pass
    out.write_text(_lineaje_payload, encoding="utf-8")  # fresh capture per recording run

    from _replay_fixture import build_config_yaml, prepare_hermetic_extras, real_model_block

    home = Path(tempfile.mkdtemp(prefix="record-gw-"))
    cfg = home / "config.yaml"
    _lineaje_payload = build_config_yaml(model_block=real_model_block(model), home=home)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in main).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:14ce7d29968a39eed920cf0c3ec24e0fee34de79b40b03044f28415a1b5068e0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:14ce7d29968a39eed920cf0c3ec24e0fee34de79b40b03044f28415a1b5068e0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/record_gateway.py', 'line': 108, 'function': 'main'}, 'file': 'backend/scripts/record_gateway.py', 'line': 108, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=108)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload, encoding="utf-8")
    # Override (not setdefault): the recorder must be hermetic, so an outer
    # DEER_FLOW_HOME can't leak in and shift prompt-affecting paths/skills.
    os.environ["DEER_FLOW_HOME"] = str(home)
    os.environ["DEER_FLOW_CONFIG_PATH"] = str(cfg)
    os.environ["DEER_FLOW_EXTENSIONS_CONFIG_PATH"] = str(prepare_hermetic_extras(home))
    os.environ.setdefault("AUTH_JWT_SECRET", "record-secret")
    os.environ["PYTHONPATH"] = os.pathsep.join(p for p in (str(_BACKEND), str(_BACKEND / "tests"), os.environ.get("PYTHONPATH", "")) if p)

    _install_capture(out)

    import uvicorn

    _lineaje_payload = f"[record-gw] model={model} out={out} port={port}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4554af3b2737159cfbb0981452413880144c20f3ce831d7870938917440d0c3d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4554af3b2737159cfbb0981452413880144c20f3ce831d7870938917440d0c3d', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/record_gateway.py', 'line': 121, 'function': 'main'}, 'file': 'backend/scripts/record_gateway.py', 'line': 121, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload, flush=True)
    uvicorn.run("app.gateway.app:app", host="127.0.0.1", port=port, log_level="warning")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
