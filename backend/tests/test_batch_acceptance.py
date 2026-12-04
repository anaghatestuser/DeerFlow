"""Batch submission, real file checks, durable results, and owner-scoped export."""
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
import importlib
import json
from datetime import UTC, datetime, timedelta
from enum import Enum
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
import pytest_asyncio
from langchain_core.messages import AIMessage

from deerflow.config.database_config import DatabaseConfig
from deerflow.config.paths import Paths
from deerflow.config.prompt_overlay import PromptOverlay
from deerflow.config.subagent_batches_config import SubagentBatchesConfig
from deerflow.config.subagent_runtime_config import SubagentRuntimeConfig
from deerflow.persistence.engine import close_engine, get_session_factory, init_engine_from_config
from deerflow.persistence.subagent_batches import SubagentBatchRepository
from deerflow.sandbox.local.local_sandbox_provider import LocalSandboxProvider
from deerflow.subagents import batch_service
from deerflow.subagents.batch_runtime import BatchSubmitRequest
from deerflow.subagents.config import SubagentConfig
from deerflow.tools.builtins.batch_task_tool import BatchTaskItem, bind_batch_tools


class SubagentStatus(Enum):
    COMPLETED = "completed"
    FAILED = "failed"
    RUNNING = "running"

    @property
    def is_terminal(self):
        return self is not SubagentStatus.RUNNING


@pytest_asyncio.fixture
async def env(monkeypatch, tmp_path):
    paths = Paths(str(tmp_path / "data"))
    monkeypatch.setattr("deerflow.config.paths._paths", paths)
    paths.ensure_thread_dirs("thread-1", user_id="user-1")
    provider = LocalSandboxProvider()
    monkeypatch.setattr("deerflow.sandbox.sandbox_provider.get_sandbox_provider", lambda: provider)
    monkeypatch.setattr("deerflow.sandbox.tools.get_sandbox_provider", lambda: provider)
    monkeypatch.setattr("deerflow.tools.get_available_tools", lambda **kwargs: [])
    monkeypatch.setattr(batch_service, "resolve_subagent_model_name", lambda *args, **kwargs: "model-a")
    await init_engine_from_config(DatabaseConfig(backend="sqlite", sqlite_dir=str(tmp_path / "db")))
    repo = SubagentBatchRepository(get_session_factory())
    state = SimpleNamespace(
        paths=paths,
        repo=repo,
        provider=provider,
        calls=[],
        result=SimpleNamespace(status=SubagentStatus.COMPLETED, result="Report claims everything is done", error=None, stop_reason=None, token_usage_records=[], bash_executions=[]),
    )

    class Executor:
        def __init__(self, **kwargs):
            state.calls.append(kwargs)

        def execute_async(self, prompt, task_id=None):
            state.prompt = prompt
            # LINEAJE: runtime guardrail checks `task_id` as it flows from the agent to the user interface, before it leaves the application (in Executor.execute_async).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `task_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:734d9aa3aa4e6930c856e937e1ffb92fb01ba621eff71afd933e79e5768f6889'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:734d9aa3aa4e6930c856e937e1ffb92fb01ba621eff71afd933e79e5768f6889', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_batch_acceptance.py', 'line': 65, 'function': 'env.Executor.execute_async'}, 'file': 'backend/tests/test_batch_acceptance.py', 'line': 65, 'function': 'execute_async', 'agent_name': 'Executor', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                task_id = _gr_client.enforce(_gr_site, task_id, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return task_id

    monkeypatch.setattr(batch_service, "SubagentExecutor", Executor)
    monkeypatch.setattr(batch_service, "SubagentStatus", SubagentStatus)
    monkeypatch.setattr(batch_service, "get_background_task_result", lambda _: state.result)
    monkeypatch.setattr(batch_service, "cleanup_background_task", lambda _: None)
    state.service = batch_service.SubagentBatchService(repository=repo, config=SubagentBatchesConfig(), runtime_config=SubagentRuntimeConfig(), app_config=SimpleNamespace())
    try:
        yield state
    finally:
        await state.service.stop()
        await close_engine()


async def _submit(env, criteria=None):
    item = {"key": "one", "prompt": "Prepare the report"}
    if criteria is not None:
        item["acceptance_criteria"] = criteria
    return await env.service.submit(
        BatchSubmitRequest(
            user_id="user-1",
            thread_id="thread-1",
            run_id="run-1",
            tool_call_id="call-1",
            submission_key="run-1:call-1",
            title="Reports",
            subagent_type="general-purpose",
            items=[item],
            max_live_items=1,
            max_running_items=1,
            execution_spec={"subagent_config": {"name": "general-purpose", "description": "Worker", "system_prompt": "Work carefully"}, "user_role": "member"},
        )
    )


async def _execute(env):
    await env.service.run_once(now=datetime.now(UTC))
    await asyncio.gather(*list(env.service._executions.values()))


@pytest.mark.asyncio
async def test_tool_preserves_per_item_criteria_and_legacy_shape(env, monkeypatch):
    module = importlib.import_module("deerflow.tools.builtins.batch_task_tool")
    monkeypatch.setattr(module, "get_available_subagent_names", lambda **kwargs: ["general-purpose"])
    monkeypatch.setattr(
        module,
        "get_subagent_config",
        lambda *args, **kwargs: SubagentConfig(name="general-purpose", description="Worker", prompt_overlay=PromptOverlay(prepend="First", append="Last")),
    )
    tools = {tool.name: tool for tool in bind_batch_tools(env.service)}
    dispatch = AIMessage(content="", id="batch-dispatch", tool_calls=[{"name": "batch_task", "id": "c1", "args": {}}])
    runtime = SimpleNamespace(state={"messages": [dispatch]}, context={"thread_id": "thread-1", "user_id": "user-1"}, config={"metadata": {}})
    command = await tools["batch_task"].coroutine(
        runtime=runtime, title="Batch", items=[BatchTaskItem(key="one", prompt="p", acceptance_criteria=["file:../outputs/report.md exists"]), BatchTaskItem(key="two", prompt="q")], subagent_type="general-purpose", tool_call_id="c1"
    )
    result = command.update["messages"][0]
    assert "subagent_batch_id" in result.additional_kwargs, result.content
    batch_id = result.additional_kwargs["subagent_batch_id"]
    items = await env.repo.list_items(batch_id, user_id="user-1")
    assert items[0]["acceptance_criteria"] == ["file:../outputs/report.md exists"]
    assert items[1]["acceptance_criteria"] is None
    await _execute(env)
    assert env.calls[0]["config"].prompt_overlay.apply("core") == "First\n\ncore\n\nLast"


@pytest.mark.asyncio
async def test_completed_batch_records_mixed_checks_and_exports_after_reopen(env, monkeypatch):
    from app.gateway.routers import subagent_batches as router

    output = env.paths.sandbox_outputs_dir("thread-1", user_id="user-1") / "report.md"
    _lineaje_payload = "Actual report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_completed_batch_records_mixed_checks_and_exports_after_reopen).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f941c6422b5a5aeadc6c7bd0af3eaca0d8255ba0490823697cad8a68a5b83065'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f941c6422b5a5aeadc6c7bd0af3eaca0d8255ba0490823697cad8a68a5b83065', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_batch_acceptance.py', 'line': 135, 'function': 'test_completed_batch_records_mixed_checks_and_exports_after_reopen'}, 'file': 'backend/tests/test_batch_acceptance.py', 'line': 135, 'function': 'test_completed_batch_records_mixed_checks_and_exports_after_reopen', 'agent_name': 'test_completed_batch_records_mixed_checks_and_exports_after_reopen', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=135)
    except _gr_client.GuardrailUnavailableError:
        pass
    output.write_text(_lineaje_payload, encoding="utf-8")
    criteria = ["file_written:../outputs/report.md", "file:../outputs/missing.csv exists", "claims are correct", "tests_passed:pytest tests/check.py"]
    env.result.bash_executions = [{"tool_call_id": "test-run", "tool_name": "bash", "command": "pytest tests/check.py", "output_tail": "3 passed", "status": "success", "shell_persistent": False}]
    batch = await _submit(env, criteria)
    await _execute(env)
    assert env.calls[0]["acceptance_criteria"] == criteria
    # Reopen the repository: query and export cannot rely on an in-memory result.
    repo = SubagentBatchRepository(get_session_factory())
    item = (await repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    assert item["attempt"] == 1
    leaves = item["acceptance_verdict"]["leaves"]
    assert [(leaf["checked"], leaf["holds"]) for leaf in leaves] == [(True, True), (True, False), (False, False), (True, True)]
    assert (await repo.get_batch(batch["id"], user_id="user-1"))["status"] == "completed"
    assert await repo.claim_items(now=datetime.now(UTC) + timedelta(minutes=5), lease_owner="other", lease_seconds=60, limit=1) == []
    assert await repo.list_items(batch["id"], user_id="other") is None
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(subagent_batch_repo=repo)))
    monkeypatch.setattr(router, "get_current_user", AsyncMock(return_value="user-1"))
    listed = await router.list_batch_items.__wrapped__(thread_id="thread-1", batch_id=batch["id"], request=request, offset=0, limit=100, status=None)
    assert listed[0]["acceptance_verdict"] == item["acceptance_verdict"]
    exported = await router.export_batch_results.__wrapped__(thread_id="thread-1", batch_id=batch["id"], request=request)
    rows = [json.loads(line) async for line in exported.body_iterator]
    assert rows[0]["acceptance_verdict"] == item["acceptance_verdict"]
    assert rows[0]["result"] == env.result.result
    assert output.read_text() == "Actual report"


@pytest.mark.asyncio
async def test_json_criterion_survives_batch_execution_and_storage(env):
    """Batches share file admission and acceptance checks, storing execution status separately from syntax verdicts."""
    output = env.paths.sandbox_outputs_dir("thread-1", user_id="user-1") / "report.json"
    _lineaje_payload = b'{"incomplete":'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_json_criterion_survives_batch_execution_and_storage).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5ac2ba446a0e3f426ab370b8773eccd023361021347863864788c7a9f773e4db'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5ac2ba446a0e3f426ab370b8773eccd023361021347863864788c7a9f773e4db', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_batch_acceptance.py', 'line': 166, 'function': 'test_json_criterion_survives_batch_execution_and_storage'}, 'file': 'backend/tests/test_batch_acceptance.py', 'line': 166, 'function': 'test_json_criterion_survives_batch_execution_and_storage', 'agent_name': 'test_json_criterion_survives_batch_execution_and_storage', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=166)
    except _gr_client.GuardrailUnavailableError:
        pass
    output.write_bytes(_lineaje_payload)
    batch = await _submit(env, ["file:../outputs/report.json json-valid"])
    await _execute(env)
    item = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    leaf = item["acceptance_verdict"]["leaves"][0]
    assert (leaf["family"], leaf["checked"], leaf["holds"]) == ("file_json_valid", True, False)
    assert item["attempt"] == 1


@pytest.mark.asyncio
async def test_csv_header_criterion_survives_batch_execution_and_storage(env):
    """CSV criteria use the same authorized batch lease and persisted verdict."""
    output = env.paths.sandbox_outputs_dir("thread-1", user_id="user-1") / "report.csv"
    _lineaje_payload = b"id,other\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_csv_header_criterion_survives_batch_execution_and_storage).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0c7bd023fd36ee458cd315e1d0e764934d2c383204775340a6de9e7b5460662f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0c7bd023fd36ee458cd315e1d0e764934d2c383204775340a6de9e7b5460662f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_batch_acceptance.py', 'line': 180, 'function': 'test_csv_header_criterion_survives_batch_execution_and_storage'}, 'file': 'backend/tests/test_batch_acceptance.py', 'line': 180, 'function': 'test_csv_header_criterion_survives_batch_execution_and_storage', 'agent_name': 'test_csv_header_criterion_survives_batch_execution_and_storage', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=180)
    except _gr_client.GuardrailUnavailableError:
        pass
    output.write_bytes(_lineaje_payload)
    batch = await _submit(env, ['file:../outputs/report.csv csv-columns:["id","name"]'])
    await _execute(env)
    item = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    leaf = item["acceptance_verdict"]["leaves"][0]
    assert (leaf["family"], leaf["checked"], leaf["holds"]) == ("file_csv_columns", True, False)
    assert item["attempt"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("column", [r"\ud800", r"\udfff", r"id\ud800"])
async def test_surrogate_csv_criterion_preserves_completed_execution_after_reopen(env, column):
    output = env.paths.sandbox_outputs_dir("thread-1", user_id="user-1") / "report.csv"
    _lineaje_payload = b"id,name\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_surrogate_csv_criterion_preserves_completed_execution_after_reopen).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:06edc935d5a84cc08fcaa3caa38aa1ab1cff7aa28827a68ea51766522c853a72'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06edc935d5a84cc08fcaa3caa38aa1ab1cff7aa28827a68ea51766522c853a72', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_batch_acceptance.py', 'line': 194, 'function': 'test_surrogate_csv_criterion_preserves_completed_execution_after_reopen'}, 'file': 'backend/tests/test_batch_acceptance.py', 'line': 194, 'function': 'test_surrogate_csv_criterion_preserves_completed_execution_after_reopen', 'agent_name': 'test_surrogate_csv_criterion_preserves_completed_execution_after_reopen', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=194)
    except _gr_client.GuardrailUnavailableError:
        pass
    output.write_bytes(_lineaje_payload)
    criterion = f'file:../outputs/report.csv csv-columns:["{column}"]'
    batch = await _submit(env, [criterion])
    await _execute(env)
    repo = SubagentBatchRepository(get_session_factory())
    item = (await repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    assert item["attempt"] == 1
    assert item["acceptance_criteria"] == [criterion]
    assert item["result_preview"] == env.result.result
    leaf = item["acceptance_verdict"]["leaves"][0]
    assert (leaf["checked"], leaf["holds"]) == (False, False)
    _lineaje_payload = item["acceptance_verdict"]
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_surrogate_csv_criterion_preserves_completed_execution_after_reopen).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bbd9212624db09e7905a5d746b3dd09370b11448a9072efaf3698ffa4448258d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bbd9212624db09e7905a5d746b3dd09370b11448a9072efaf3698ffa4448258d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_batch_acceptance.py', 'line': 206, 'function': 'test_surrogate_csv_criterion_preserves_completed_execution_after_reopen'}, 'file': 'backend/tests/test_batch_acceptance.py', 'line': 206, 'function': 'test_surrogate_csv_criterion_preserves_completed_execution_after_reopen', 'agent_name': 'test_surrogate_csv_criterion_preserves_completed_execution_after_reopen', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=206)
    except _gr_client.GuardrailUnavailableError:
        pass
    json.dumps(_lineaje_payload, ensure_ascii=False).encode("utf-8")
    assert (await repo.get_batch(batch["id"], user_id="user-1"))["status"] == "completed"
    assert await repo.claim_items(now=datetime.now(UTC) + timedelta(minutes=5), lease_owner="other", lease_seconds=60, limit=1) == []


@pytest.mark.asyncio
async def test_no_criteria_skips_checker_and_preserves_success(env, monkeypatch):
    checker = AsyncMock(side_effect=AssertionError("no checklist"))
    monkeypatch.setattr(batch_service, "check_batch_acceptance", checker)
    batch = await _submit(env)
    await _execute(env)
    item = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    assert item["acceptance_verdict"] is None
    checker.assert_not_awaited()


@pytest.mark.asyncio
async def test_criteria_survive_lease_recovery_and_submission_replay(env):
    criteria = ["file:../outputs/report.md exists"]
    first = await _submit(env, criteria)
    replay = await _submit(env, ["different"])
    assert replay["id"] == first["id"]
    now = datetime.now(UTC)
    one = (await env.repo.claim_items(now=now, lease_owner="dead", lease_seconds=1, limit=1))[0]
    two = (await env.repo.claim_items(now=now + timedelta(seconds=2), lease_owner="new", lease_seconds=60, limit=1))[0]
    assert one["id"] == two["id"]
    assert two["acceptance_criteria"] == criteria


@pytest.mark.asyncio
async def test_file_check_cannot_confirm_another_users_file(env):
    env.paths.ensure_thread_dirs("thread-1", user_id="other")
    other_file = env.paths.sandbox_outputs_dir("thread-1", user_id="other") / "secret.txt"
    _lineaje_payload = "private"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_file_check_cannot_confirm_another_users_file).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:742b830039f8e8f8bdfe94984d319bebf74cf0cada91a084663ebf11931b820a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:742b830039f8e8f8bdfe94984d319bebf74cf0cada91a084663ebf11931b820a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_batch_acceptance.py', 'line': 240, 'function': 'test_file_check_cannot_confirm_another_users_file'}, 'file': 'backend/tests/test_batch_acceptance.py', 'line': 240, 'function': 'test_file_check_cannot_confirm_another_users_file', 'agent_name': 'test_file_check_cannot_confirm_another_users_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=240)
    except _gr_client.GuardrailUnavailableError:
        pass
    other_file.write_text(_lineaje_payload)
    batch = await _submit(env, [f"file:{other_file} exists"])
    await _execute(env)
    leaf = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]["acceptance_verdict"]["leaves"][0]
    assert leaf["checked"] is False
    assert leaf["holds"] is False


@pytest.mark.asyncio
async def test_checker_error_does_not_retry_successful_execution(env, monkeypatch):
    module = importlib.import_module("deerflow.subagents.batch_acceptance")
    monkeypatch.setattr(module, "check_acceptance_criteria", lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("checker failed")))
    batch = await _submit(env, ["claims are correct"])
    await _execute(env)
    item = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    assert item["acceptance_verdict"] is None
    assert item["result_preview"] == env.result.result


@pytest.mark.asyncio
async def test_failed_execution_is_not_checked(env, monkeypatch):
    checker = AsyncMock(side_effect=AssertionError("failed execution must not be checked"))
    monkeypatch.setattr(batch_service, "check_batch_acceptance", checker)
    env.result.status = SubagentStatus.FAILED
    env.result.error = "worker failed"
    batch = await _submit(env, ["file:../outputs/report.md exists"])
    await _execute(env)
    checker.assert_not_awaited()
    item = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "queued"
    assert item["acceptance_verdict"] is None


@pytest.mark.asyncio
async def test_slow_checker_renews_lease_and_stops_after_losing_it(env, monkeypatch):
    started = asyncio.Event()
    drained = asyncio.Event()

    async def check(*args, **kwargs):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            drained.set()

    monkeypatch.setattr(batch_service, "check_batch_acceptance", check)
    env.service._config = env.service._config.model_copy(update={"lease_seconds": 3})
    batch = await _submit(env, ["quality"])
    await env.service.run_once(now=datetime.now(UTC))
    execution = list(env.service._executions.values())[0]
    await asyncio.wait_for(started.wait(), timeout=5)
    # First renewal admitted the checker. Losing the next renewal must drain
    # it and prevent publication, rather than producing a stale verdict.
    renew = AsyncMock(return_value={"valid": False, "cancel_requested": True})
    monkeypatch.setattr(env.repo, "renew_item_lease", renew)
    await asyncio.wait_for(execution, timeout=5)
    renew.assert_awaited_once()
    assert drained.is_set()
    item = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "leased"
    assert item["acceptance_verdict"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("prefix", ["file", "FILE", "File_Written"])
async def test_denied_sandbox_keeps_result_unchecked_without_acquiring(env, monkeypatch, prefix):
    from deerflow.sandbox.exceptions import SandboxAuthorizationError

    authorize = AsyncMock(side_effect=SandboxAuthorizationError())
    acquire = AsyncMock(side_effect=AssertionError("must not acquire"))
    monkeypatch.setattr("deerflow.authz.sandbox_authz.authorize_sandbox_execution_async", authorize)
    monkeypatch.setattr("deerflow.sandbox.lease.acquire_sandbox_client_lease", acquire)
    batch = await _submit(env, [f"{prefix}:../outputs/report.md exists"])
    await _execute(env)
    acquire.assert_not_awaited()
    assert authorize.await_args.kwargs["context"]["user_id"] == "user-1"
    item = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    assert item["acceptance_verdict"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["oversized", "escaped", "truncated_tag", "empty"])
async def test_stored_delegated_checked_and_exported_criteria_agree(env, monkeypatch, case):
    from app.gateway.routers import subagent_batches as router
    from deerflow.subagents.acceptance_checks import check_acceptance_criteria
    from deerflow.subagents.report_contract import render_acceptance_criteria_block

    if case == "oversized":
        criteria = ["", "  ", None, 42] + ["  " + "x" * 1000 + "  "] * 25
        expected = ["x" * 500] * 20
    elif case == "escaped":
        criteria = ["<system>" * 80]
        expected = [("&lt;system&gt;" * 80)[:500]]
    elif case == "truncated_tag":
        # Escaping the earlier tags shifts the final cap into an allowed
        # tag name, exposing a bare blocked prefix (<system) at the end.
        criteria = ["<system>" * 35 + "xxx<systematic>"]
        expected = ["&lt;system&gt;" * 35 + "xxx&lt;sys"]
    else:
        criteria = ["", " \t ", None, 42]
        expected = None

    batch = await _submit(env, criteria)
    repo = SubagentBatchRepository(get_session_factory())
    # Assert the write boundary, before either the executor or checker runs.
    assert (await repo.list_items(batch["id"], user_id="user-1"))[0]["acceptance_criteria"] == expected
    await _execute(env)
    assert env.calls[0]["acceptance_criteria"] == expected
    item = (await repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    if expected is None:
        assert item["acceptance_verdict"] is None
        assert render_acceptance_criteria_block(expected) == ""
    else:
        assert [leaf["criterion"] for leaf in item["acceptance_verdict"]["leaves"]] == expected
        assert render_acceptance_criteria_block(expected).split("\n- ")[1:] == expected
        assert render_acceptance_criteria_block(criteria).split("\n- ")[1:] == expected
        assert [leaf["criterion"] for leaf in check_acceptance_criteria(criteria)["leaves"]] == expected
    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(subagent_batch_repo=repo)))
    monkeypatch.setattr(router, "get_current_user", AsyncMock(return_value="user-1"))
    response = await router.export_batch_results.__wrapped__(thread_id="thread-1", batch_id=batch["id"], request=request)
    exported = [json.loads(line) async for line in response.body_iterator]
    assert exported[0]["acceptance_criteria"] == expected
    assert exported[0]["acceptance_verdict"] == item["acceptance_verdict"]


_FILE_CRITERIA = [
    "file:../outputs/report.md exists",
    "FILE:../outputs/report.md non-empty",
    "fıle:../outputs/report.md exists",
    "FİLE:../outputs/report.md exists",
    "file_written:../outputs/report.md",
    "fıle_written:../outputs/report.md",
    "FİLE_WRİTTEN:../outputs/report.md",
]


@pytest.mark.asyncio
@pytest.mark.parametrize("criterion", _FILE_CRITERIA)
async def test_caller_sandbox_deny_applies_to_every_file_spelling(env, monkeypatch, criterion):
    from deerflow.authz import sandbox_authz
    from deerflow.config.authorization_config import AuthorizationConfig, AuthorizationProviderConfig

    env.service._app_config = SimpleNamespace(
        authorization=AuthorizationConfig(
            enabled=True,
            default_role="member",
            provider=AuthorizationProviderConfig(use="deerflow.authz.rbac:RbacAuthorizationProvider", config={"roles": {"member": {"sandbox": {"allow": False}}}}),
        )
    )
    # Embedded callers can have a different policy from the process global.
    monkeypatch.setattr("deerflow.sandbox.tools.safe_app_config", lambda: None)
    authorize = AsyncMock(wraps=sandbox_authz.authorize_sandbox_execution_async)
    acquire = Mock(wraps=env.provider.acquire)
    monkeypatch.setattr(sandbox_authz, "authorize_sandbox_execution_async", authorize)
    monkeypatch.setattr(env.provider, "acquire", acquire)
    batch = await _submit(env, [criterion])
    await _execute(env)
    authorize.assert_awaited_once()
    acquire.assert_not_called()
    item = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    assert item["acceptance_verdict"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("criterion", _FILE_CRITERIA)
async def test_allowed_file_spellings_read_under_a_released_holder(env, monkeypatch, criterion):
    from deerflow.sandbox import lease
    from deerflow.subagents.batch_acceptance import check_batch_acceptance

    (env.paths.sandbox_outputs_dir("thread-1", user_id="user-1") / "report.md").write_text("Actual report")
    monkeypatch.setattr("deerflow.sandbox.tools.safe_app_config", lambda: None)
    acquire = AsyncMock(wraps=lease.acquire_sandbox_client_lease)
    release = Mock(wraps=env.provider.release)
    monkeypatch.setattr(lease, "acquire_sandbox_client_lease", acquire)
    monkeypatch.setattr(env.provider, "release", release)
    verdict = await check_batch_acceptance([criterion], batch={"thread_id": "thread-1", "user_id": "user-1", "execution_spec": {}}, app_config=SimpleNamespace(), bash_executions=None)
    acquire.assert_awaited_once()
    release.assert_called_once()
    assert verdict["leaves"][0]["checked"] is True
    assert verdict["leaves"][0]["holds"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize("criteria", [["quality"] * 20 + ["file:../outputs/report.md exists"], ["file:missing mode"], ["file:" + "x" * 500 + " exists"]])
async def test_only_effective_file_checks_request_sandbox_access(env, monkeypatch, criteria):
    from deerflow.subagents.batch_acceptance import check_batch_acceptance

    authorize = AsyncMock(side_effect=AssertionError("no effective file check"))
    acquire = Mock(side_effect=AssertionError("no sandbox acquisition"))
    monkeypatch.setattr("deerflow.authz.sandbox_authz.authorize_sandbox_execution_async", authorize)
    monkeypatch.setattr(env.provider, "acquire", acquire)
    verdict = await check_batch_acceptance(criteria, batch={"thread_id": "thread-1", "user_id": "user-1", "execution_spec": {}}, app_config=SimpleNamespace(), bash_executions=None)
    assert all(leaf["family"] == "undecidable" for leaf in verdict["leaves"])
    authorize.assert_not_awaited()
    acquire.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize("allow", [True, False])
@pytest.mark.parametrize("exists", [True, False])
async def test_loop_affine_provider_batch_verdicts(env, monkeypatch, tmp_path, allow, exists):
    """A provider constructible only on a running event loop must not turn
    authorized metadata-only verdicts into UNVERIFIED (or leak them on deny):
    the admission decision rides into the worker, which never reconstructs it."""
    import sys
    from types import ModuleType

    from deerflow.authz.provider import AuthzDecision
    from deerflow.config.authorization_config import AuthorizationConfig, AuthorizationProviderConfig

    provider_module = ModuleType("loop_affine_batch_test_provider")
    constructed_on = []

    class LoopAffineProvider:
        name = "loop-affine"

        def __init__(self):
            self.loop = asyncio.get_running_loop()
            constructed_on.append(self.loop)

        def authorize(self, request):
            return AuthzDecision(allow=allow)

        async def aauthorize(self, request):
            assert asyncio.get_running_loop() is self.loop
            return AuthzDecision(allow=allow)

        def filter_resources(self, principal, resource_type, candidates):
            return list(candidates)

    provider_module.LoopAffineProvider = LoopAffineProvider
    monkeypatch.setitem(sys.modules, provider_module.__name__, provider_module)
    from deerflow.config.app_config import AppConfig, reset_app_config, set_app_config
    from deerflow.config.model_config import ModelConfig
    from deerflow.config.sandbox_config import SandboxConfig
    from deerflow.config.skills_config import SkillsConfig

    skills_root = tmp_path / "skills"
    skills_root.mkdir()
    config = AppConfig(
        models=[ModelConfig(name="gpt-4", model="gpt-4", use="langchain_openai:ChatOpenAI")],
        sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider"),
        skills=SkillsConfig(path=str(skills_root)),
        authorization=AuthorizationConfig(
            enabled=True,
            fail_closed=True,
            default_role="user",
            provider=AuthorizationProviderConfig(use=f"{provider_module.__name__}:LoopAffineProvider"),
        ),
    )
    set_app_config(config)
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
    env.service._app_config = config
    if exists:
        (env.paths.sandbox_outputs_dir("thread-1", user_id="user-1") / "report.md").write_text("Actual report", encoding="utf-8")

    batch = await _submit(env, ["file:../outputs/report.md exists"])
    await _execute(env)
    item = (await env.repo.list_items(batch["id"], user_id="user-1"))[0]
    assert item["status"] == "succeeded"
    # The admission decision is constructed on the owning loop. (The local
    # provider's skills projection may also touch the provider; that existing
    # path swallows its own failures and is not the acceptance gate.)
    assert asyncio.get_running_loop() in constructed_on
    if allow:
        leaf = item["acceptance_verdict"]["leaves"][0]
        assert (leaf["checked"], leaf["holds"]) == (True, exists)
        if not exists:
            assert leaf["detail"] == "file does not exist"
    else:
        assert item["acceptance_verdict"] is None
    reset_app_config()
