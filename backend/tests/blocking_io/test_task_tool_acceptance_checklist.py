"""Regression: the acceptance checklist must not block the event loop.

RFC #4651 PR4 runs deterministic acceptance checks (``file:`` leaves read
through the sandbox) on the ``task`` tool's completed branch — an async path
on the LangGraph event loop. The whole check is offloaded with
``asyncio.to_thread`` in ``task_tool``; this anchor locks that offload.

Under the strict Blockbuster context (this directory's conftest), any blocking
IO reached from ``deerflow.*`` while on the event loop raises
``BlockingError``.

The content reader is injected here as a **blocking probe**: it does real
file IO against the real local filesystem. What must be pinned is that the
reader call never executes on the event loop, not that today's sandbox read
happens to be cheap — a remote sandbox provider turns the same call into
network IO. If the offload is removed, the main test fails; the meta-check
below proves the probe has teeth by calling the checker directly on the loop.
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
from enum import Enum
from pathlib import Path
from types import SimpleNamespace

import pytest
from langchain_core.messages import ToolMessage

from deerflow.subagents.config import SubagentConfig

# importlib.import_module binds the real module: the package attribute
# ``deerflow.tools.builtins.task_tool`` is shadowed by the StructuredTool.
task_tool_module = importlib.import_module("deerflow.tools.builtins.task_tool")

pytestmark = pytest.mark.asyncio


class _FakeSubagentStatus(Enum):
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed_out"


def _blocking_probe_reader(probe_file: Path):
    """A content reader that performs real blocking file IO."""

    def read(_runtime, path: str) -> str:
        # Real filesystem IO: trips the strict gate when it runs on the loop.
        return probe_file.read_text(encoding="utf-8")

    # LINEAJE: runtime guardrail checks `read` as it flows from the agent to the user interface, before it leaves the application (in _blocking_probe_reader).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `read` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9631aa50a4e6e1a4b19bd9605d54bf36781d4cbf961a99e7e37c5bc2d0493f7e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9631aa50a4e6e1a4b19bd9605d54bf36781d4cbf961a99e7e37c5bc2d0493f7e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 53, 'function': '_blocking_probe_reader'}, 'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 53, 'function': '_blocking_probe_reader', 'agent_name': '_blocking_probe_reader', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        read = _gr_client.enforce(_gr_site, read, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return read


def _runtime(tmp_path: Path) -> SimpleNamespace:
    workspace = tmp_path / "user-data" / "workspace"
    outputs = tmp_path / "user-data" / "outputs"
    workspace.mkdir(parents=True, exist_ok=True)
    outputs.mkdir(parents=True, exist_ok=True)
    return SimpleNamespace(
        state={
            "sandbox": {"sandbox_id": "local"},
            "thread_data": {
                "workspace_path": str(workspace),
                "uploads_path": str(tmp_path / "user-data" / "uploads"),
                "outputs_path": str(outputs),
            },
        },
        context={"thread_id": "thread-1"},
        config={"metadata": {"model_name": "ark-model", "trace_id": "trace-1"}},
    )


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


def _patch_task_tool_boundary(monkeypatch, tmp_path: Path) -> None:
    """Mock only the external boundaries; the offload under guard stays real."""
    monkeypatch.setattr(
        "deerflow.sandbox.tools.read_current_file_content",
        _blocking_probe_reader(tmp_path / "probe.txt"),
    )

    class DummyExecutor:
        def __init__(self, **kwargs):
            pass

        def execute_async(self, prompt, task_id=None):
            return task_id or "generated-task-id"

    monkeypatch.setattr(task_tool_module, "SubagentStatus", _FakeSubagentStatus)
    monkeypatch.setattr(task_tool_module, "SubagentExecutor", DummyExecutor)
    monkeypatch.setattr(
        task_tool_module,
        "get_subagent_config",
        lambda _name: SubagentConfig(
            name="general-purpose",
            description="General helper",
            system_prompt="Base system prompt",
            max_turns=50,
            timeout_seconds=10,
        ),
    )
    monkeypatch.setattr(task_tool_module, "get_background_task_result", lambda _id: _completed_result())
    monkeypatch.setattr(task_tool_module, "get_stream_writer", lambda: lambda _event: None)
    # Pre-existing blocking call (managed-subagents registry resolves the
    # config base dir via os.getcwd on the loop) unrelated to this anchor —
    # scoped out so the test stays pinned to the checklist offload.
    monkeypatch.setattr(task_tool_module, "get_available_subagent_names", lambda **kwargs: ["general-purpose"])

    async def _no_sleep(_: float) -> None:
        return None

    monkeypatch.setattr(task_tool_module.asyncio, "sleep", _no_sleep)
    monkeypatch.setattr("deerflow.tools.get_available_tools", lambda **kwargs: [])


async def test_acceptance_checklist_file_leaf_is_offloaded(monkeypatch, tmp_path):
    """The completed branch runs file-leaf stat+read off the event loop."""
    _lineaje_payload = "probe body"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_acceptance_checklist_file_leaf_is_offloaded).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4be60425d8a064bf028228fe38e7d60e32e87d4008002ad26465f241495fd4d5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4be60425d8a064bf028228fe38e7d60e32e87d4008002ad26465f241495fd4d5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 132, 'function': 'test_acceptance_checklist_file_leaf_is_offloaded'}, 'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 132, 'function': 'test_acceptance_checklist_file_leaf_is_offloaded', 'agent_name': 'test_acceptance_checklist_file_leaf_is_offloaded', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=132)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "probe.txt").write_text(_lineaje_payload, encoding="utf-8")
    # The size probe stats the real host path (local sandbox), so the
    # criterion's target must exist on disk.
    (tmp_path / "user-data" / "outputs").mkdir(parents=True, exist_ok=True)
    _lineaje_payload = "real body"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_acceptance_checklist_file_leaf_is_offloaded).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:36df9c43c8e9c71b435e4b86243d3d178fe7c51cd767b206e7ff17fbcb762c1d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:36df9c43c8e9c71b435e4b86243d3d178fe7c51cd767b206e7ff17fbcb762c1d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 136, 'function': 'test_acceptance_checklist_file_leaf_is_offloaded'}, 'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 136, 'function': 'test_acceptance_checklist_file_leaf_is_offloaded', 'agent_name': 'test_acceptance_checklist_file_leaf_is_offloaded', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=136)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "user-data" / "outputs" / "report.md").write_text(_lineaje_payload, encoding="utf-8")
    _patch_task_tool_boundary(monkeypatch, tmp_path)

    tool = task_tool_module.task_tool
    invoke = getattr(tool, "coroutine", None) or getattr(tool, "func", None)
    assert invoke is not None
    command = await invoke(
        runtime=_runtime(tmp_path),
        description="test",
        prompt="p",
        subagent_type="general-purpose",
        tool_call_id="tc-blocking-io",
        acceptance_criteria=["file:../outputs/report.md exists"],
    )

    messages = command.update["messages"]
    assert len(messages) == 1
    message = messages[0]
    assert isinstance(message, ToolMessage)
    verdict = message.additional_kwargs["subagent_acceptance_verdict"]
    assert verdict["leaves"][0]["checked"] is True
    assert verdict["leaves"][0]["holds"] is True


@pytest.mark.parametrize("permitted", [True, False])
@pytest.mark.parametrize("exists", [True, False])
async def test_json_acceptance_check_is_offloaded(monkeypatch, tmp_path, permitted, exists):
    """Ordinary delegation authorizes JSON reads in a worker thread and reports an unverified verdict on denial."""
    from deerflow.authz.rbac import RbacAuthorizationProvider
    from deerflow.config.authorization_config import AuthorizationConfig

    runtime = _runtime(tmp_path)
    provider = RbacAuthorizationProvider(roles={"user": {"sandbox": {"allow": "*" if permitted else []}}})
    config = SimpleNamespace(authorization=AuthorizationConfig(enabled=True))
    monkeypatch.setattr("deerflow.authz.sandbox_authz.resolve_authorization_provider", lambda config: provider)
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
    runtime.context.update(user_id="user-1", user_role="user")
    if exists:
        _lineaje_payload = b'{"ok": true}'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_json_acceptance_check_is_offloaded).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:560b8f83b55e108ec0016274292f0571fc330c41919bdad46f6e54f49d7ed010'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:560b8f83b55e108ec0016274292f0571fc330c41919bdad46f6e54f49d7ed010', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 174, 'function': 'test_json_acceptance_check_is_offloaded'}, 'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 174, 'function': 'test_json_acceptance_check_is_offloaded', 'agent_name': 'test_json_acceptance_check_is_offloaded', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=174)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "user-data" / "outputs" / "report.json").write_bytes(_lineaje_payload)
    _patch_task_tool_boundary(monkeypatch, tmp_path)
    command = await task_tool_module.task_tool.coroutine(
        runtime=runtime,
        prompt="p",
        subagent_type="general-purpose",
        tool_call_id="tc-json-check",
        acceptance_criteria=["file:../outputs/report.json json-valid"],
    )
    verdict = command.update["messages"][0].additional_kwargs["subagent_acceptance_verdict"]
    assert verdict["all_hold"] is (permitted and exists)
    assert verdict["leaves"][0]["family"] == "file_json_valid"
    assert verdict["leaves"][0]["checked"] is permitted


@pytest.mark.parametrize("permitted", [True, False])
@pytest.mark.parametrize("exists", [True, False])
async def test_file_existence_acceptance_check_is_offloaded(monkeypatch, tmp_path, permitted, exists):
    """Ordinary delegation authorizes metadata probes in a worker thread and reports an unverified verdict on denial."""
    from deerflow.authz.rbac import RbacAuthorizationProvider
    from deerflow.config.authorization_config import AuthorizationConfig

    runtime = _runtime(tmp_path)
    _lineaje_payload = "probe body"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_file_existence_acceptance_check_is_offloaded).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:631c08d890dc163cc56e3a94823949e924dec0216205ffdf037d666dae00458e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:631c08d890dc163cc56e3a94823949e924dec0216205ffdf037d666dae00458e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 197, 'function': 'test_file_existence_acceptance_check_is_offloaded'}, 'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 197, 'function': 'test_file_existence_acceptance_check_is_offloaded', 'agent_name': 'test_file_existence_acceptance_check_is_offloaded', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=197)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "probe.txt").write_text(_lineaje_payload, encoding="utf-8")
    provider = RbacAuthorizationProvider(roles={"user": {"sandbox": {"allow": "*" if permitted else []}}})
    config = SimpleNamespace(authorization=AuthorizationConfig(enabled=True))
    monkeypatch.setattr("deerflow.authz.sandbox_authz.resolve_authorization_provider", lambda config: provider)
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
    runtime.context.update(user_id="user-1", user_role="user")
    if exists:
        _lineaje_payload = "real body"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_file_existence_acceptance_check_is_offloaded).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:14cc592ac0287508a5588a995487b6243b884ed1cfd5d34a58b4a5a250135694'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:14cc592ac0287508a5588a995487b6243b884ed1cfd5d34a58b4a5a250135694', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 204, 'function': 'test_file_existence_acceptance_check_is_offloaded'}, 'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 204, 'function': 'test_file_existence_acceptance_check_is_offloaded', 'agent_name': 'test_file_existence_acceptance_check_is_offloaded', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=204)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "user-data" / "outputs" / "report.md").write_text(_lineaje_payload, encoding="utf-8")
    _patch_task_tool_boundary(monkeypatch, tmp_path)
    command = await task_tool_module.task_tool.coroutine(
        runtime=runtime,
        prompt="p",
        subagent_type="general-purpose",
        tool_call_id="tc-file-check",
        acceptance_criteria=["file:../outputs/report.md exists"],
    )
    verdict = command.update["messages"][0].additional_kwargs["subagent_acceptance_verdict"]
    assert verdict["all_hold"] is (permitted and exists)
    assert verdict["leaves"][0]["family"] == "file_exists"
    assert verdict["leaves"][0]["checked"] is permitted


async def test_blocking_probe_reader_actually_trips_the_gate(monkeypatch, tmp_path):
    """Meta-check: the same read on the event loop must raise BlockingError,
    so the anchor above cannot go vacuously green. (The size probe is
    injected here so the read is reached: the real prober's broad failure
    isolation swallows a BlockingError into an UNVERIFIED leaf — by design,
    since Blockbuster intercepts the syscall before it can block.)"""
    from blockbuster import BlockingError

    from deerflow.subagents.acceptance_checks import check_acceptance_criteria

    _lineaje_payload = "probe body"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_blocking_probe_reader_actually_trips_the_gate).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3fb164b5dc3984d5c822700e572c4441243886ecdf8d7bd1a9640120690a0d0f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3fb164b5dc3984d5c822700e572c4441243886ecdf8d7bd1a9640120690a0d0f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 229, 'function': 'test_blocking_probe_reader_actually_trips_the_gate'}, 'file': 'backend/tests/blocking_io/test_task_tool_acceptance_checklist.py', 'line': 229, 'function': 'test_blocking_probe_reader_actually_trips_the_gate', 'agent_name': 'test_blocking_probe_reader_actually_trips_the_gate', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=229)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "probe.txt").write_text(_lineaje_payload, encoding="utf-8")
    thread_data = {
        "workspace_path": str(tmp_path / "user-data" / "workspace"),
        "outputs_path": str(tmp_path / "user-data" / "outputs"),
    }

    with pytest.raises(BlockingError):
        check_acceptance_criteria(
            ["file:../outputs/report.md exists"],
            runtime=None,
            thread_data=thread_data,
            content_reader=_blocking_probe_reader(tmp_path / "probe.txt"),
            size_prober=lambda _rt, _p, _td: 10,
        )
