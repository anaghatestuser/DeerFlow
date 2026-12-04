"""A subagent must build its chat model off the loop it is executed on.

``SubagentExecutor._create_agent`` is awaited from ``_aexecute`` on the
persistent isolated subagent loop that every concurrent delegated task shares --
not the Gateway request loop. It constructed the chat model inline, and
provider construction can read local credentials -- the Codex provider loads the
Codex CLI ``auth.json`` while it is built -- so every delegated task did
synchronous file IO on that loop before its first model call. The real Codex
provider is built here so that IO stays inside the strict gate; inference never
runs.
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


import importlib
import json
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from deerflow.agents.middlewares import tool_error_handling_middleware
from deerflow.models.openai_codex_provider import CodexChatModel

pytestmark = pytest.mark.asyncio

_MISSING = object()


@contextmanager
def _real_subagent_executor() -> Iterator[SimpleNamespace]:
    """Import the real executor despite the suite-level circular-import mock.

    ``deerflow.models`` and ``deerflow.agents`` stay real here: this test builds
    an actual Codex provider and patches the real middleware builder.
    """
    original_executor = sys.modules.get("deerflow.subagents.executor", _MISSING)
    parent_module = sys.modules.get("deerflow.subagents")
    original_parent_executor = getattr(parent_module, "executor", _MISSING) if parent_module is not None else _MISSING

    sys.modules.pop("deerflow.subagents.executor", None)
    try:
        module = importlib.import_module("deerflow.subagents.executor")
        yield module
    finally:
        if original_executor is _MISSING:
            sys.modules.pop("deerflow.subagents.executor", None)
        else:
            sys.modules["deerflow.subagents.executor"] = original_executor

        if parent_module is not None:
            if original_parent_executor is _MISSING:
                try:
                    delattr(parent_module, "executor")
                except AttributeError:
                    pass
            else:
                parent_module.executor = original_parent_executor


def _codex_config():
    from deerflow.config.app_config import AppConfig

    return AppConfig.model_validate(
        {
            "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
            "models": [
                {
                    "name": "fixture-codex",
                    "model": "fixture-model",
                    "use": "deerflow.models.openai_codex_provider:CodexChatModel",
                }
            ],
            "memory": {"enabled": False},
        }
    )


@pytest.fixture
def credential_reads(tmp_path, monkeypatch):
    """Real Codex credential loading, with the thread of every read recorded."""
    credentials = tmp_path / "auth.json"
    _lineaje_payload = json.dumps({"access_token": "fixture-token", "account_id": "fixture-account"})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in credential_reads).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ed2f69f125f6f6da475e071282c84df589bde678e8b948c2770fc77b8ea9d6a6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ed2f69f125f6f6da475e071282c84df589bde678e8b948c2770fc77b8ea9d6a6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_subagent_model_offloop.py', 'line': 112, 'name': 'executor'}, 'invocation': {'file': 'backend/tests/blocking_io/test_subagent_model_offloop.py', 'line': 86, 'function': 'credential_reads'}, 'file': 'backend/tests/blocking_io/test_subagent_model_offloop.py', 'line': 86, 'function': 'credential_reads', 'agent_name': 'credential_reads', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=86)
    except _gr_client.GuardrailUnavailableError:
        pass
    credentials.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("CODEX_AUTH_PATH", str(credentials))
    reads = []
    original_load = CodexChatModel._load_codex_auth

    def record(self):
        reads.append(threading.get_ident())
        return original_load(self)

    monkeypatch.setattr(CodexChatModel, "_load_codex_auth", record)
    # LINEAJE: runtime guardrail checks `reads` as it flows from the agent to the user interface, before it leaves the application (in credential_reads).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `reads` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:44dad642e0a56c1ef00269de206a929bd69f7cbdae68013c2c76826386d14f25'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:44dad642e0a56c1ef00269de206a929bd69f7cbdae68013c2c76826386d14f25', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_subagent_model_offloop.py', 'line': 112, 'name': 'executor'}, 'invocation': {'file': 'backend/tests/blocking_io/test_subagent_model_offloop.py', 'line': 96, 'function': 'credential_reads'}, 'file': 'backend/tests/blocking_io/test_subagent_model_offloop.py', 'line': 96, 'function': 'credential_reads', 'agent_name': 'credential_reads', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        reads = _gr_client.enforce(_gr_site, reads, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return reads


async def test_subagent_builds_its_chat_model_off_the_loop(credential_reads, monkeypatch):
    from deerflow.subagents.config import SubagentConfig

    loop_thread = threading.get_ident()
    with _real_subagent_executor() as executor_module:
        # The anchoring line is the model build; keep the middleware chain and
        # the compiled graph out of the test.
        monkeypatch.setattr(tool_error_handling_middleware, "build_subagent_runtime_middlewares", lambda **kwargs: [])
        monkeypatch.setattr(
            executor_module,
            "create_agent",
            lambda **kwargs: SimpleNamespace(get_graph=lambda: SimpleNamespace(nodes={})),
        )
        executor = executor_module.SubagentExecutor(
            config=SubagentConfig(name="probe", description="probe", model="fixture-codex"),
            tools=[],
            app_config=_codex_config(),
        )

        await executor._create_agent(tools=[])

    assert credential_reads, "the Codex provider was never constructed"
    assert all(ident != loop_thread for ident in credential_reads), "provider construction blocks the subagent loop"
