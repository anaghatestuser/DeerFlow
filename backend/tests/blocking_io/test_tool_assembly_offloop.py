"""Regression: tool assembly runs off the event loop (issue #5172).

``get_available_tools()`` may block on MCP cache initialization while it runs
on async agent-assembly paths. The offload dispatches the (unchanged,
synchronous) assembly to the dedicated assembly pool (``asyncio.to_thread``'
s default-executor alternative) at the async entry points: ``task_tool``,
``SubagentBatchService._execute_item``, the Gateway run worker's agent
construction (``run_agent`` -> ``agent_factory`` -> lead-agent assembly), and
the checkpoint state-accessor build (``abuild_checkpoint_state_accessor`` ->
``build_thread_checkpoint_state_accessor``).

Under the strict Blockbuster context (this directory's conftest), any
blocking IO reached from ``deerflow.*`` while on the event loop raises
``BlockingError``. ``get_available_tools`` is injected here as a **blocking
probe** (real file IO): what must be pinned is that the assembly call never
executes on the event loop, not that today's assembly happens to be cheap —
a slow or hung stdio MCP server turns the same call into a full-loop stall.
If an entry point is flattened back to a plain call, the main test fails;
the meta-check below proves the probe has teeth by calling it directly on
the loop.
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
import threading
from enum import Enum
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from langchain_core.messages import ToolMessage

from deerflow.config.extensions_config import ExtensionsConfig
from deerflow.extensions import get_agent_build_extensions
from deerflow.runtime.events.store.memory import MemoryRunEventStore
from deerflow.runtime.runs.manager import RunManager
from deerflow.runtime.runs.worker import RunContext, run_agent
from deerflow.subagents.config import SubagentConfig

# importlib.import_module binds the real module: the package attribute
# ``deerflow.tools.builtins.task_tool`` is shadowed by the StructuredTool.
task_tool_module = importlib.import_module("deerflow.tools.builtins.task_tool")
batch_service_module = importlib.import_module("deerflow.subagents.batch_service")
# Imported at module scope: the first import of app.gateway.services pulls in
# fastapi/pydantic, whose one-time metadata reads must not run inside a gated
# test item.
gateway_services = importlib.import_module("app.gateway.services")

pytestmark = pytest.mark.asyncio


class _FakeSubagentStatus(Enum):
    COMPLETED = "completed"
    FAILED = "failed"
    RUNNING = "running"

    @property
    def is_terminal(self) -> bool:
        return self is not _FakeSubagentStatus.RUNNING


def _blocking_probe_tools(probe_file: Path, observed_threads: list | None = None):
    """A ``get_available_tools`` replacement performing real blocking file IO."""

    def get_tools(**_kwargs):
        # Real filesystem IO: trips the strict gate when it runs on the loop.
        body = probe_file.read_text(encoding="utf-8")
        if observed_threads is not None:
            observed_threads.append(threading.current_thread())
        return [body]

    # LINEAJE: runtime guardrail checks `get_tools` as it flows from the agent to the user interface, before it leaves the application (in _blocking_probe_tools).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `get_tools` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:eecc73df291436c7fb6da0ad931628cb80dd02fec3694aa176789bf603a3fb08'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eecc73df291436c7fb6da0ad931628cb80dd02fec3694aa176789bf603a3fb08', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 337, 'name': 'DummyStreamAgent'}, 'invocation': {'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 75, 'function': '_blocking_probe_tools'}, 'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 75, 'function': '_blocking_probe_tools', 'agent_name': '_blocking_probe_tools', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        get_tools = _gr_client.enforce(_gr_site, get_tools, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return get_tools


def _completed_result() -> SimpleNamespace:
    return SimpleNamespace(
        status=_FakeSubagentStatus.COMPLETED,
        ai_messages=[],
        result="done",
        error=None,
        stop_reason=None,
        token_usage_records=[],
        usage_reported=False,
        tool_receipts=None,
        bash_executions=None,
    )


class _DummyExecutor:
    def __init__(self, **_kwargs):
        pass

    def execute_async(self, _prompt, task_id=None):
        return task_id or "generated-task-id"


async def test_task_tool_assembles_off_loop(monkeypatch, tmp_path):
    """task_tool dispatches get_available_tools to a worker thread."""
    _lineaje_payload = "probe body"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_task_tool_assembles_off_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e2ad170f2e92b7dfd4655c4a8b69fd9cf504f5e53153cfd051e40fd94fbf30e5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e2ad170f2e92b7dfd4655c4a8b69fd9cf504f5e53153cfd051e40fd94fbf30e5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 337, 'name': 'DummyStreamAgent'}, 'invocation': {'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 102, 'function': 'test_task_tool_assembles_off_loop'}, 'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 102, 'function': 'test_task_tool_assembles_off_loop', 'agent_name': 'test_task_tool_assembles_off_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=102)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "probe.txt").write_text(_lineaje_payload, encoding="utf-8")
    observed_threads: list = []
    monkeypatch.setattr(
        "deerflow.tools.get_available_tools",
        _blocking_probe_tools(tmp_path / "probe.txt", observed_threads),
    )
    monkeypatch.setattr(task_tool_module, "SubagentStatus", _FakeSubagentStatus)
    monkeypatch.setattr(task_tool_module, "SubagentExecutor", _DummyExecutor)
    monkeypatch.setattr(
        task_tool_module,
        "get_subagent_config",
        lambda _name, **_kwargs: SubagentConfig(
            name="general-purpose",
            description="General helper",
            system_prompt="Base system prompt",
            max_turns=50,
            timeout_seconds=10,
        ),
    )
    monkeypatch.setattr(task_tool_module, "get_available_subagent_names", lambda **_kwargs: ["general-purpose"])
    monkeypatch.setattr(task_tool_module, "get_background_task_result", lambda _task_id: _completed_result())
    monkeypatch.setattr(task_tool_module, "get_stream_writer", lambda: lambda _event: None)

    async def _no_sleep(_: float) -> None:
        return None

    monkeypatch.setattr(task_tool_module.asyncio, "sleep", _no_sleep)

    workspace = tmp_path / "user-data" / "workspace"
    workspace.mkdir(parents=True, exist_ok=True)
    runtime = SimpleNamespace(
        state={
            "sandbox": {"sandbox_id": "local"},
            "thread_data": {
                "workspace_path": str(workspace),
                "uploads_path": str(tmp_path / "user-data" / "uploads"),
                "outputs_path": str(tmp_path / "user-data" / "outputs"),
            },
        },
        context={"thread_id": "thread-1"},
        config={"metadata": {"model_name": "ark-model", "trace_id": "trace-1"}},
    )

    tool = task_tool_module.task_tool
    invoke = getattr(tool, "coroutine", None) or getattr(tool, "func", None)
    assert invoke is not None
    command = await invoke(
        runtime=runtime,
        description="test",
        prompt="p",
        subagent_type="general-purpose",
        tool_call_id="tc-offloop",
    )

    messages = command.update["messages"]
    assert len(messages) == 1
    assert isinstance(messages[0], ToolMessage)
    assert observed_threads, "tool assembly must be invoked"
    assert all(thread is not threading.main_thread() for thread in observed_threads)


async def test_task_tool_inherit_app_config_resolves_off_loop(monkeypatch, tmp_path):
    """task_tool's inherit-path ``get_app_config`` fallback dispatches to a worker thread.

    ``get_app_config()`` stats and hashes the config file and revalidates the
    extensions config on **every** call, so the fallback the inherit branch
    takes when neither the runtime nor the caller threads an app config must
    not run it on the loop. The existing ``test_task_tool_assembles_off_loop``
    cannot cover this: its runtime sets ``metadata.model_name``, so the
    ``selected_model`` branch replaces ``config`` and the inherit fallback
    never fires — which is why the gate missed this stall.
    """
    _lineaje_payload = "probe body"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_task_tool_inherit_app_config_resolves_off_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e22698c0d84e68fb8f0746f44e910c6cec04918a8188a2e9f75ea7c8e7ebeab7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e22698c0d84e68fb8f0746f44e910c6cec04918a8188a2e9f75ea7c8e7ebeab7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 337, 'name': 'DummyStreamAgent'}, 'invocation': {'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 174, 'function': 'test_task_tool_inherit_app_config_resolves_off_loop'}, 'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 174, 'function': 'test_task_tool_inherit_app_config_resolves_off_loop', 'agent_name': 'test_task_tool_inherit_app_config_resolves_off_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=174)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "probe.txt").write_text(_lineaje_payload, encoding="utf-8")
    observed_threads: list = []
    fallback_app_config = SimpleNamespace(models=[SimpleNamespace(name="default-model")])

    def _blocking_probe_app_config():
        # Real filesystem IO: trips the strict gate when it runs on the loop.
        probe_file.read_text(encoding="utf-8")
        observed_threads.append(threading.current_thread())
        return fallback_app_config

    probe_file = tmp_path / "probe.txt"
    monkeypatch.setattr(task_tool_module, "get_app_config", _blocking_probe_app_config)
    monkeypatch.setattr(task_tool_module, "SubagentStatus", _FakeSubagentStatus)
    monkeypatch.setattr(task_tool_module, "SubagentExecutor", _DummyExecutor)
    monkeypatch.setattr(
        task_tool_module,
        "get_subagent_config",
        lambda _name, **_kwargs: SubagentConfig(
            name="general-purpose",
            description="General helper",
            system_prompt="Base system prompt",
            max_turns=50,
            timeout_seconds=10,
        ),
    )
    monkeypatch.setattr(task_tool_module, "get_available_subagent_names", lambda **_kwargs: ["general-purpose"])
    observed_tools_kwargs: list[dict] = []

    def _record_tools(**kwargs):
        observed_tools_kwargs.append(kwargs)
        return []

    monkeypatch.setattr("deerflow.tools.get_available_tools", _record_tools)
    monkeypatch.setattr(task_tool_module, "get_background_task_result", lambda _task_id: _completed_result())
    monkeypatch.setattr(task_tool_module, "get_stream_writer", lambda: lambda _event: None)

    async def _no_sleep(_: float) -> None:
        return None

    monkeypatch.setattr(task_tool_module.asyncio, "sleep", _no_sleep)

    tool = task_tool_module.task_tool
    invoke = getattr(tool, "coroutine", None) or getattr(tool, "func", None)
    assert invoke is not None
    command = await invoke(
        runtime=None,
        description="test",
        prompt="p",
        subagent_type="general-purpose",
        tool_call_id="tc-inherit-offloop",
    )

    messages = command.update["messages"]
    assert len(messages) == 1
    assert isinstance(messages[0], ToolMessage)
    assert observed_threads, "the inherit app-config fallback must be invoked"
    assert all(thread is not threading.main_thread() for thread in observed_threads)
    assert observed_tools_kwargs, "tool assembly must be invoked"
    assert all(kwargs.get("app_config") is fallback_app_config for kwargs in observed_tools_kwargs)


async def test_batch_item_assembles_off_loop(monkeypatch, tmp_path):
    """SubagentBatchService._execute_item dispatches assembly to a worker thread."""
    _lineaje_payload = "probe body"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_batch_item_assembles_off_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2f5651587c302ef85c237bb8de566dd5a68de395d139954f46bfb2d8c8130c3d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2f5651587c302ef85c237bb8de566dd5a68de395d139954f46bfb2d8c8130c3d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 337, 'name': 'DummyStreamAgent'}, 'invocation': {'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 237, 'function': 'test_batch_item_assembles_off_loop'}, 'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 237, 'function': 'test_batch_item_assembles_off_loop', 'agent_name': 'test_batch_item_assembles_off_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=237)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "probe.txt").write_text(_lineaje_payload, encoding="utf-8")
    observed_threads: list = []
    monkeypatch.setattr(
        "deerflow.tools.get_available_tools",
        _blocking_probe_tools(tmp_path / "probe.txt", observed_threads),
    )
    monkeypatch.setattr(batch_service_module, "SubagentStatus", _FakeSubagentStatus)
    monkeypatch.setattr(batch_service_module, "SubagentExecutor", _DummyExecutor)
    monkeypatch.setattr(
        batch_service_module,
        "get_background_task_result",
        lambda _execution_id: _completed_result(),
    )
    monkeypatch.setattr(
        batch_service_module,
        "request_cancel_background_task",
        lambda _execution_id: None,
    )
    monkeypatch.setattr(
        batch_service_module,
        "resolve_subagent_model_name",
        lambda *_args, **_kwargs: "test-model",
    )

    service = batch_service_module.SubagentBatchService(
        repository=SimpleNamespace(
            mark_item_running=None,
            renew_item_lease=None,
            finalize_item=None,
        ),
        config=SimpleNamespace(
            lease_seconds=10.0,
            poll_interval_seconds=1.0,
            max_result_chars=1000,
            result_preview_max_chars=200,
        ),
        runtime_config=SimpleNamespace(),
        app_config=SimpleNamespace(),
        execution_capacity=None,
    )

    finalize_calls: list[dict] = []

    async def _finalize_item(item_id, **kwargs):
        finalize_calls.append({"item_id": item_id, **kwargs})

    async def _renew_item_lease(item_id, **_kwargs):
        return {"valid": True, "cancel_requested": False}

    service._repository = SimpleNamespace(finalize_item=_finalize_item, renew_item_lease=_renew_item_lease)

    item = {
        "id": "item-1",
        "item_key": "key-1",
        "prompt": "do the thing",
        "batch": {
            "id": "batch-1",
            "thread_id": "thread-1",
            "user_id": "user-1",
            "run_id": None,
            "execution_spec": {
                "subagent_config": {
                    "name": "general-purpose",
                    "description": "General helper",
                    "system_prompt": "Base system prompt",
                    "model": "test-model",
                    "max_turns": 5,
                    "timeout_seconds": 10,
                },
            },
        },
    }

    await service._execute_item(item, lease_owner="assembly-claim")

    assert len(finalize_calls) == 1
    assert finalize_calls[0]["item_id"] == "item-1"
    assert finalize_calls[0]["succeeded"] is True
    assert observed_threads, "tool assembly must be invoked"
    assert all(thread is not threading.main_thread() for thread in observed_threads)


async def test_run_agent_assembles_off_loop(monkeypatch, tmp_path):
    """run_agent dispatches agent_factory (lead-agent assembly) to a worker thread."""
    cfg = tmp_path / "extensions_config.json"
    _lineaje_payload = json.dumps({"mcpServers": {}, "skills": {}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_run_agent_assembles_off_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0d56d4006c77d6fe85d3db02308d647469835d512c9a54791b9443de37b6ed1b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0d56d4006c77d6fe85d3db02308d647469835d512c9a54791b9443de37b6ed1b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 337, 'name': 'DummyStreamAgent'}, 'invocation': {'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 322, 'function': 'test_run_agent_assembles_off_loop'}, 'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 322, 'function': 'test_run_agent_assembles_off_loop', 'agent_name': 'test_run_agent_assembles_off_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=322)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(cfg))
    observed_threads: list = []
    # Sentinel bound via ctx.extensions: pins that run_assembly() preserves
    # ContextVars, so bind_agent_build_extensions reaches the factory. Dropping
    # the ctx.run in run_assembly makes the factory observe the startup
    # fallback instead, with no error — this is the regression nothing else
    # in the suite catches.
    sentinel_extensions = SimpleNamespace(
        id="sentinel-extensions",
        needs_task_store=False,
        has_task_lifecycle=False,
    )
    observed_extensions: list = []

    class _DummyStreamAgent:
        async def astream(self, graph_input, config=None, stream_mode=None, subgraphs=False):
            yield {"messages": []}

    def _factory(*, config):
        observed_threads.append(threading.current_thread())
        observed_extensions.append(get_agent_build_extensions())
        # Real production blocking read (executed inside a deerflow.* frame):
        # trips the strict gate when the factory runs on the loop.
        ExtensionsConfig.from_file()
        return _DummyStreamAgent()

    run_manager = RunManager()
    record = await run_manager.create("thread-1")

    await run_agent(
        SimpleNamespace(publish=AsyncMock(), publish_end=AsyncMock(), cleanup=AsyncMock()),
        run_manager,
        record,
        ctx=RunContext(checkpointer=None, event_store=MemoryRunEventStore(), extensions=sentinel_extensions),
        agent_factory=_factory,
        graph_input={},
        config={},
    )

    assert observed_threads, "agent assembly must be invoked"
    assert all(thread is not threading.main_thread() for thread in observed_threads)
    assert observed_extensions == [sentinel_extensions], "the factory must observe the run-bound extension snapshot, not the startup fallback"


async def test_state_accessor_build_assembles_off_loop(monkeypatch, tmp_path):
    """abuild_checkpoint_state_accessor dispatches assembly to the assembly pool."""
    cfg = tmp_path / "extensions_config.json"
    _lineaje_payload = json.dumps({"mcpServers": {}, "skills": {}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_state_accessor_build_assembles_off_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:67dc505ca25e739189f817a4f7baadad82186ae5f92dfd3d95e7c243d16223f0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:67dc505ca25e739189f817a4f7baadad82186ae5f92dfd3d95e7c243d16223f0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 337, 'name': 'DummyStreamAgent'}, 'invocation': {'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 370, 'function': 'test_state_accessor_build_assembles_off_loop'}, 'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 370, 'function': 'test_state_accessor_build_assembles_off_loop', 'agent_name': 'test_state_accessor_build_assembles_off_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=370)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(cfg))
    observed_threads: list = []

    ctx = SimpleNamespace(
        checkpointer=None,
        store=None,
        checkpoint_channel_mode="full",
        checkpoint_snapshot_frequency=None,
        app_config=None,
    )
    monkeypatch.setattr(gateway_services, "get_run_context", lambda _request: ctx)

    async def _no_assistant(_request, _thread_id, **_kwargs):
        return None

    monkeypatch.setattr(gateway_services, "resolve_thread_assistant_id", _no_assistant)

    def _resolve_factory(_assistant_id):
        # A fresh factory per resolution: the accessor graph cache validates
        # the factory identity, so this always misses and always reaches the
        # probe regardless of what earlier tests left cached.
        def _factory(*, config):
            observed_threads.append(threading.current_thread())
            # Real production blocking read (executed inside a deerflow.* frame):
            # trips the strict gate when the factory runs on the loop.
            ExtensionsConfig.from_file()
            return SimpleNamespace()

        # LINEAJE: runtime guardrail checks `_factory` as it flows from the agent to the user interface, before it leaves the application (in _DummyExecutor._resolve_factory).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `_factory` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:64723e82d70d041434769eb54581de411eb93070f32e526df4b51b96319af921'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:64723e82d70d041434769eb54581de411eb93070f32e526df4b51b96319af921', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 337, 'name': 'DummyStreamAgent'}, 'invocation': {'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 399, 'function': 'test_state_accessor_build_assembles_off_loop._resolve_factory'}, 'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 399, 'function': '_resolve_factory', 'agent_name': '_DummyExecutor', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _factory = _gr_client.enforce(_gr_site, _factory, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return _factory

    monkeypatch.setattr(gateway_services, "resolve_agent_factory", _resolve_factory)

    await gateway_services.build_thread_checkpoint_state_accessor(SimpleNamespace(), thread_id="thread-1")

    assert observed_threads, "agent assembly must be invoked"
    assert all(thread is not threading.main_thread() for thread in observed_threads)


async def test_extensions_config_read_trips_the_gate(monkeypatch, tmp_path):
    """Meta-check: reading the extensions config from ``deerflow.*`` code on
    the event loop must raise BlockingError — the exact syscall class issue
    #5172 is about — so the anchors above cannot go vacuously green. (The
    probe's own ``read_text`` trips through the same gate, proven here with
    the production reader instead of a test-file stack, which the
    ``scanned_modules`` filter would ignore.)"""
    from blockbuster import BlockingError

    cfg = tmp_path / "extensions_config.json"
    _lineaje_payload = json.dumps({"mcpServers": {}, "skills": {}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_extensions_config_read_trips_the_gate).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aaf7dd22c070eab3f85c205cf7eb7c5fede7441ea6cf3f172583ca67160d6f9d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aaf7dd22c070eab3f85c205cf7eb7c5fede7441ea6cf3f172583ca67160d6f9d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 337, 'name': 'DummyStreamAgent'}, 'invocation': {'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 419, 'function': 'test_extensions_config_read_trips_the_gate'}, 'file': 'backend/tests/blocking_io/test_tool_assembly_offloop.py', 'line': 419, 'function': 'test_extensions_config_read_trips_the_gate', 'agent_name': 'test_extensions_config_read_trips_the_gate', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=419)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(cfg))

    with pytest.raises(BlockingError):
        ExtensionsConfig.from_file()
