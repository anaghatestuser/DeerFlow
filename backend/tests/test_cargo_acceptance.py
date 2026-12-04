"""Cargo's empty test targets must not invalidate completed sibling tests."""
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
import importlib.util
import os
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from langchain_core.messages import AIMessage
from langchain_core.tools import StructuredTool
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.prebuilt import ToolNode

from deerflow.agents.middlewares.tool_error_handling_middleware import ToolErrorHandlingMiddleware
from deerflow.sandbox.local.local_sandbox import LocalSandbox, PathMapping
from deerflow.subagents.acceptance_checks import check_acceptance_criteria, render_acceptance_section, render_acceptance_segment

# Each parametrization compiles the fixture from a cold target directory, and a
# loaded CI runner can spend far longer than the compile itself on toolchain
# startup. 60s occasionally expired mid-compile, which surfaces as "Exit Code:
# 124" instead of a test summary; the run is still bounded by the harness.
CARGO_BUILD_TIMEOUT = 180


def _summary(passed=0, failed=0, ignored=0):
    return f"test result: {'FAILED' if failed else 'ok'}. {passed} passed; {failed} failed; {ignored} ignored; 0 measured; 0 filtered out; finished in 0.00s"


def _verdict(output, **overrides):
    execution = {"command": "cargo test", "output_tail": output, "status": "success", "shell_persistent": False, **overrides}
    return check_acceptance_criteria(["tests_passed:cargo test"], bash_executions=[execution])


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("ignored", [0, 2])
@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_successful_tests_survive_complete_empty_target_summaries(reverse, ignored, newline):
    records = [_summary(passed=2), _summary(ignored=ignored)]
    if reverse:
        records.reverse()
    verdict = _verdict(newline.join(records))
    assert verdict["all_hold"] is True
    assert verdict["unchecked"] == []
    assert "[holds]" in render_acceptance_section(verdict)
    assert "execution evidence only" in render_acceptance_section(verdict)
    assert "acceptance:" in render_acceptance_segment(verdict)


@pytest.mark.parametrize("output", [_summary(), _summary(ignored=3), _summary() + "\n" + _summary(ignored=1)])
def test_only_empty_or_ignored_targets_remain_unverified(output):
    verdict = _verdict(output)
    assert (verdict["leaves"][0]["checked"], verdict["all_hold"]) == (False, False)
    assert "[UNVERIFIED]" in render_acceptance_section(verdict)


@pytest.mark.parametrize("output", ["test result: ok", "test result: ok. 0", _summary() + "\ntest result: ok"])
def test_bare_cargo_success_banner_cannot_supply_test_count_evidence(output):
    verdict = _verdict(output)
    assert (verdict["leaves"][0]["checked"], verdict["all_hold"]) == (False, False)


@pytest.mark.parametrize("banner", ["OK", "all tests passed", "test result: ok. 2 passed; 0 failed"])
def test_zero_target_records_need_a_complete_positive_cargo_sibling(banner):
    verdict = _verdict(_summary() + "\n" + banner)
    assert (verdict["leaves"][0]["checked"], verdict["all_hold"]) == (False, False)


def test_positive_counts_do_not_bypass_output_attribution():
    verdict = _verdict(_summary(passed=2) + "\n" + _summary(), command="echo 'unrelated'; cargo test")
    assert verdict["leaves"][0]["checked"] is False


@pytest.mark.parametrize(
    "zero",
    [
        _summary().split("; 0 filtered out")[0],
        "warning: " + _summary(),
        _summary().replace("finished in 0.00s", "finished in"),
        _summary().replace("0 ignored", "9" * 100 + " ignored"),
        "0 passed in 0.1s",
        "Ran 0 tests\nOK",
    ],
)
def test_incomplete_or_other_runner_zero_evidence_is_not_silenced(zero):
    verdict = _verdict(_summary(passed=2) + "\n" + zero)
    assert (verdict["leaves"][0]["checked"], verdict["all_hold"]) == (False, False)


@pytest.mark.parametrize("failure", [_summary(failed=1), _summary(failed=1).replace("FAILED", "ok"), "error: doctest failed"])
@pytest.mark.parametrize("reverse", [False, True])
def test_failure_in_a_sibling_target_still_wins(failure, reverse):
    # Cargo normally exits nonzero; the terminal FAILED/count summary must
    # also prevent a positive verdict if a surrounding runner swallows it.
    records = [_summary(passed=2), _summary(), failure]
    output = "\n".join(reversed(records) if reverse else records)
    if failure.startswith("error:"):
        verdict = _verdict(output, status="error")
    else:
        verdict = _verdict(output)
    assert (verdict["leaves"][0]["checked"], verdict["all_hold"]) == (True, False)
    assert "[does not hold]" in render_acceptance_section(verdict)


@pytest.mark.parametrize("overrides", [{"shell_persistent": True}, {"shell_persistent": None}, {"command_truncated": True}])
def test_empty_target_handling_does_not_bypass_execution_provenance(overrides):
    verdict = _verdict(_summary(passed=2) + "\n" + _summary(), **overrides)
    assert verdict["leaves"][0]["checked"] is False


@pytest.fixture
def executor_module(monkeypatch):
    # conftest preloads an executor stub; harvest from the production module.
    path = Path(__file__).parents[1] / "packages/harness/deerflow/subagents/executor.py"
    spec = importlib.util.spec_from_file_location("_cargo_evidence_executor", path)
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, module)
    spec.loader.exec_module(module)
    # LINEAJE: runtime guardrail checks `module` as it flows from the agent to the user interface, before it leaves the application (in executor_module).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `module` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a9adefed8cf9ed2b9bcd79f9d0a05b76720c307d368d4207b00017993eb0519a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a9adefed8cf9ed2b9bcd79f9d0a05b76720c307d368d4207b00017993eb0519a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_cargo_acceptance.py', 'line': 121, 'function': 'executor_module'}, 'file': 'backend/tests/test_cargo_acceptance.py', 'line': 121, 'function': 'executor_module', 'agent_name': 'executor_module', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        module = _gr_client.enforce(_gr_site, module, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return module


class SandboxMessages(MessagesState):
    sandbox: dict


@pytest.mark.skipif(os.name == "nt" or shutil.which("cargo") is None, reason="POSIX Cargo integration requires an installed Rust toolchain")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "source,selection,expected",
    [
        ("#[test] fn unit() { assert_eq!(2 + 2, 4); }", "", (True, True)),
        ("/// ```\n/// assert_eq!(2 + 2, 4);\n/// ```\npub fn documented() {}", "", (True, True)),
        ("#[test] #[ignore] fn ignored() {}", "", (False, False)),
        ('#[test] fn broken() { panic!("broken"); }', "", (True, False)),
        ("/// ```\n/// assert_eq!(1, 2);\n/// ```\npub fn documented() {}\n#[test] fn unit() {}", "", (True, False)),
        ("#[test] fn unit() {}", " no_test_matches", (False, False)),
    ],
    ids=["unit-with-empty-doc", "doc-with-empty-unit", "ignored", "failed-unit", "failed-doc", "filtered"],
)
async def test_native_cargo_output_reaches_parent_acceptance_through_tool_node(tmp_path, monkeypatch, executor_module, source, selection, expected):
    # LocalSandbox starts an independent subprocess without inheriting make's
    # jobserver FDs. Stale flags produce long Cargo/rustdoc warnings that can
    # displace the test summaries from the intentionally bounded evidence tail.
    for variable in ("MAKEFLAGS", "MFLAGS", "CARGO_MAKEFLAGS"):
        monkeypatch.delenv(variable, raising=False)
    (tmp_path / "src").mkdir()
    _lineaje_payload = '[package]\nname = "acceptance_fixture"\nversion = "0.1.0"\nedition = "2021"\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_native_cargo_output_reaches_parent_acceptance_through_tool_node).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:061c8a46d11def60380ca16587c45f434c10d06ab69e18293172f9d1853960a6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:061c8a46d11def60380ca16587c45f434c10d06ab69e18293172f9d1853960a6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_cargo_acceptance.py', 'line': 149, 'function': 'test_native_cargo_output_reaches_parent_acceptance_through_tool_node'}, 'file': 'backend/tests/test_cargo_acceptance.py', 'line': 149, 'function': 'test_native_cargo_output_reaches_parent_acceptance_through_tool_node', 'agent_name': 'test_native_cargo_output_reaches_parent_acceptance_through_tool_node', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=149)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "Cargo.toml").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `source` as it flows from the agent to a file, before it is written to disk (in test_native_cargo_output_reaches_parent_acceptance_through_tool_node).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3543114d934a285d02f7ce9305cc41eebe2fb6c50e6d48ba0123293632ba8114'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3543114d934a285d02f7ce9305cc41eebe2fb6c50e6d48ba0123293632ba8114', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_cargo_acceptance.py', 'line': 150, 'function': 'test_native_cargo_output_reaches_parent_acceptance_through_tool_node'}, 'file': 'backend/tests/test_cargo_acceptance.py', 'line': 150, 'function': 'test_native_cargo_output_reaches_parent_acceptance_through_tool_node', 'agent_name': 'test_native_cargo_output_reaches_parent_acceptance_through_tool_node', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        source = await _gr_client.aenforce(_gr_site, source, content_type='application/json', variable_name='source', source_file=__file__, before_line=150)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "src/lib.rs").write_text(source, encoding="utf-8")
    sandbox = LocalSandbox("cargo-evidence", path_mappings=[PathMapping("/mnt/user-data/workspace", str(tmp_path))], environment={"CARGO_TERM_COLOR": "never"})
    monkeypatch.setattr("deerflow.sandbox.sandbox_provider.get_sandbox_provider", lambda: SimpleNamespace(get=lambda sandbox_id: sandbox if sandbox_id == sandbox.id else None))
    outputs = []

    async def bash(command: str) -> str:
        output = await asyncio.to_thread(sandbox.execute_command, command, timeout=CARGO_BUILD_TIMEOUT)
        outputs.append(output)
        # LINEAJE: runtime guardrail checks `output` as it flows from the agent to the user interface, before it leaves the application (in SandboxMessages.bash).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `output` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f7c5293c0153021e3156b81a230e4401b45025379a57d54a5c702fad068f0551'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f7c5293c0153021e3156b81a230e4401b45025379a57d54a5c702fad068f0551', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_cargo_acceptance.py', 'line': 158, 'function': 'test_native_cargo_output_reaches_parent_acceptance_through_tool_node.bash'}, 'file': 'backend/tests/test_cargo_acceptance.py', 'line': 158, 'function': 'bash', 'agent_name': 'SandboxMessages', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            output = await _gr_client.aenforce(_gr_site, output, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return output

    tool = StructuredTool.from_function(coroutine=bash, name="bash", description="Execute the offline Rust fixture.")
    graph = StateGraph(SandboxMessages)
    graph.add_node("tools", ToolNode([tool], awrap_tool_call=ToolErrorHandlingMiddleware().awrap_tool_call))
    graph.add_edge(START, "tools")
    graph.add_edge("tools", END)
    command = "cargo test --offline --manifest-path /mnt/user-data/workspace/Cargo.toml" + selection
    state = await graph.compile().ainvoke(
        {
            "sandbox": {"sandbox_id": sandbox.id},
            "messages": [AIMessage(content="", tool_calls=[{"name": "bash", "id": "cargo-call", "type": "tool_call", "args": {"command": command}}])],
        }
    )
    assert len(outputs) == 1
    assert "test result:" in outputs[0], outputs[0]
    message = state["messages"][-1]
    assert (message.name, message.tool_call_id) == ("bash", "cargo-call")
    executions = executor_module._harvest_bash_executions(state)
    assert len(executions) == 1
    assert executions[0]["shell_persistent"] is False
    assert executions[0]["tool_call_id"] == "cargo-call"
    verdict = check_acceptance_criteria([f"tests_passed:{command}"], bash_executions=executions)
    assert (verdict["leaves"][0]["checked"], verdict["all_hold"]) == expected, verdict
    if expected == (True, True):
        assert "1 passed" in outputs[0] and "0 passed" in outputs[0]
        assert "[holds]" in render_acceptance_section(verdict)
    elif expected == (True, False):
        assert "Exit Code: 101" in outputs[0]
        assert executions[0]["status"] == "error"
    else:
        assert "[UNVERIFIED]" in render_acceptance_section(verdict)
