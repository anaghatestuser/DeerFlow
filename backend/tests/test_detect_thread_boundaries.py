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
import textwrap
from dataclasses import dataclass
from pathlib import Path

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import AIMessage
from langchain_core.outputs import ChatGeneration, ChatResult
from langchain_core.tools import StructuredTool
from support.detectors import thread_boundaries as detector


def _write_python(path: Path, source: str) -> Path:
    _lineaje_payload = textwrap.dedent(source).strip() + "\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_python).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:345235ba6cd396dc23f8d06311892305567186bb1d333bbefd5bded520d70283'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:345235ba6cd396dc23f8d06311892305567186bb1d333bbefd5bded520d70283', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_detect_thread_boundaries.py', 'line': 16, 'function': '_write_python'}, 'file': 'backend/tests/test_detect_thread_boundaries.py', 'line': 16, 'function': '_write_python', 'agent_name': '_write_python', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=16)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in _write_python).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cdc9d862aaa60b7ec2e623d53337c38b3fafc6e62fc2304cee6b0cf8a3d1ea30'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cdc9d862aaa60b7ec2e623d53337c38b3fafc6e62fc2304cee6b0cf8a3d1ea30', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_detect_thread_boundaries.py', 'line': 17, 'function': '_write_python'}, 'file': 'backend/tests/test_detect_thread_boundaries.py', 'line': 17, 'function': '_write_python', 'agent_name': '_write_python', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return path


def test_scan_file_detects_async_thread_and_tool_boundaries(tmp_path):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        import asyncio
        import threading
        import time
        from concurrent.futures import ThreadPoolExecutor
        from deerflow.utils.file_io import run_file_io
        from langchain.tools import tool
        from langchain_core.tools import StructuredTool

        @tool
        async def async_tool(value: int) -> str:
            return str(value)

        async def handler(model):
            await asyncio.to_thread(str, "x")
            await run_file_io(str, "y")
            model.invoke("blocking")
            time.sleep(1)

        def sync_entry():
            asyncio.run(handler(None))
            pool = ThreadPoolExecutor(max_workers=1)
            pool.submit(str, "x")
            threading.Thread(target=sync_entry).start()
            return StructuredTool.from_function(
                name="factory_tool",
                description="factory",
                coroutine=async_tool,
            )
        """,
    )

    findings = detector.scan_file(source_file, repo_root=tmp_path)
    categories = {finding.category for finding in findings}
    async_tool_finding = next(finding for finding in findings if finding.category == "ASYNC_TOOL_DEFINITION")

    assert "ASYNC_TOOL_DEFINITION" in categories
    assert async_tool_finding.function == "async_tool"
    assert async_tool_finding.async_context is True
    assert "ASYNC_THREAD_OFFLOAD" in categories
    assert "ASYNC_FILE_IO_OFFLOAD" in categories
    assert "SYNC_INVOKE_IN_ASYNC" in categories
    assert "BLOCKING_CALL_IN_ASYNC" in categories
    assert "SYNC_ASYNC_BRIDGE" in categories
    assert "THREAD_POOL" in categories
    assert "EXECUTOR_SUBMIT" in categories
    assert "RAW_THREAD" in categories
    assert "ASYNC_ONLY_TOOL_FACTORY" in categories


def test_scan_file_classifies_default_dedicated_anyio_and_loop_boundaries(tmp_path):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        import asyncio as aio
        import anyio
        from concurrent.futures import ThreadPoolExecutor as Pool
        from langchain_core.runnables import run_in_executor as dispatch
        from starlette.concurrency import run_in_threadpool as starlette_worker

        async def offload():
            loop = aio.get_running_loop()
            pool = Pool(max_workers=2)
            await aio.to_thread(str, "direct")
            await loop.run_in_executor(None, str, "stdlib-default")
            await aio.get_event_loop().run_in_executor(None, str, "chained-default")
            await dispatch(None, str, "langchain-default")
            await loop.run_in_executor(pool, str, "dedicated")
            await anyio.to_thread.run_sync(str, "anyio")
            await starlette_worker(str, "starlette")
            loop.set_default_executor(pool)
            pool.submit(str, "submitted")
            other = aio.new_event_loop()
            other.run_until_complete(aio.sleep(0))
        """,
    )

    findings = detector.scan_file(source_file, repo_root=tmp_path)
    by_category: dict[str, list[detector.BoundaryFinding]] = {}
    for finding in findings:
        by_category.setdefault(finding.category, []).append(finding)

    assert len(by_category["ASYNC_THREAD_OFFLOAD"]) == 1
    assert len(by_category["RUN_IN_DEFAULT_EXECUTOR"]) == 3
    assert len(by_category["RUN_IN_DEDICATED_EXECUTOR"]) == 1
    assert len(by_category["ANYIO_WORKER_THREAD"]) == 2
    assert len(by_category["SET_DEFAULT_EXECUTOR"]) == 1
    assert len(by_category["EXECUTOR_SUBMIT"]) == 1
    assert len(by_category["NEW_EVENT_LOOP"]) == 1
    assert {finding.boundary_kind for finding in by_category["RUN_IN_DEFAULT_EXECUTOR"]} == {detector.ASYNCIO_DEFAULT_EXECUTOR}
    assert {finding.boundary_kind for finding in by_category["ANYIO_WORKER_THREAD"]} == {detector.ANYIO_WORKER_THREAD}
    assert by_category["RUN_IN_DEDICATED_EXECUTOR"][0].boundary_kind == detector.DEDICATED_EXECUTOR
    assert by_category["NEW_EVENT_LOOP"][0].boundary_kind == detector.SEPARATE_EVENT_LOOP


def test_scan_file_discovers_same_module_thread_helper_wrappers(tmp_path):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        from asyncio import to_thread as offload

        async def _worker(func, *args):
            return await offload(func, *args)

        async def caller():
            return await _worker(str, "wrapped")
        """,
    )

    findings = detector.scan_file(source_file, repo_root=tmp_path)
    helper = next(finding for finding in findings if finding.category == "THREAD_HELPER_CALL")

    assert helper.function == "caller"
    assert helper.symbol == "_worker"
    assert helper.boundary_kind == detector.ASYNCIO_DEFAULT_EXECUTOR


def test_scan_file_classifies_dedicated_executor_helper_wrappers(tmp_path):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        import asyncio
        from concurrent.futures import ThreadPoolExecutor as Pool

        pool = Pool(max_workers=1)

        async def _worker(func, *args):
            loop = asyncio.get_running_loop()
            return await loop.run_in_executor(pool, func, *args)

        async def caller():
            return await _worker(str, "wrapped")
        """,
    )

    findings = detector.scan_file(source_file, repo_root=tmp_path)
    helper = next(finding for finding in findings if finding.category == "THREAD_HELPER_CALL")

    assert helper.function == "caller"
    assert helper.symbol == "_worker"
    assert helper.boundary_kind == detector.DEDICATED_EXECUTOR


def test_scan_file_identifies_sync_langchain_tool_fallbacks(tmp_path):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        from langchain_core.tools import BaseTool, StructuredTool, tool

        @tool
        def sync_tool(value: str) -> str:
            return value

        class SyncOnlyTool(BaseTool):
            def _run(self, value: str) -> str:
                return value

        def factory():
            return StructuredTool.from_function(
                func=sync_tool,
                name="factory_tool",
                description="sync only",
            )
        """,
    )

    findings = detector.scan_file(source_file, repo_root=tmp_path)
    fallback_categories = {finding.category: finding.boundary_kind for finding in findings if finding.category in {"SYNC_TOOL_DEFINITION", "SYNC_TOOL_CLASS_FALLBACK", "SYNC_ONLY_TOOL_FACTORY"}}

    assert fallback_categories == {
        "SYNC_TOOL_DEFINITION": detector.ASYNCIO_DEFAULT_EXECUTOR,
        "SYNC_TOOL_CLASS_FALLBACK": detector.ASYNCIO_DEFAULT_EXECUTOR,
        "SYNC_ONLY_TOOL_FACTORY": detector.ASYNCIO_DEFAULT_EXECUTOR,
    }


def test_scan_file_identifies_base_chat_model_executor_fallbacks(tmp_path):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        from langchain_core.language_models.chat_models import BaseChatModel as ChatBase

        class SyncModel(ChatBase):
            def _generate(self, messages, stop=None, run_manager=None, **kwargs):
                raise NotImplementedError

        class AsyncModel(ChatBase):
            def _generate(self, messages, stop=None, run_manager=None, **kwargs):
                raise NotImplementedError

            async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
                raise NotImplementedError

            async def _astream(self, messages, stop=None, run_manager=None, **kwargs):
                if False:
                    yield
        """,
    )

    findings = detector.scan_file(source_file, repo_root=tmp_path)
    model_fallbacks = [finding for finding in findings if finding.category in {"MODEL_AGENERATE_FALLBACK", "MODEL_ASTREAM_FALLBACK"}]

    assert [(finding.function, finding.category) for finding in model_fallbacks] == [
        ("SyncModel", "MODEL_AGENERATE_FALLBACK"),
        ("SyncModel", "MODEL_ASTREAM_FALLBACK"),
    ]
    assert {finding.boundary_kind for finding in model_fallbacks} == {detector.ASYNCIO_DEFAULT_EXECUTOR}


def test_scan_file_ignores_unqualified_threads_and_generic_method_names(tmp_path):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        class Thread:
            pass

        class Timer:
            pass

        async def handler(form, runner):
            form.submit()
            runner.invoke("not a langchain model")

        def sync_entry(runner):
            Thread()
            Timer()
            runner.ainvoke("not a langchain model")
        """,
    )

    findings = detector.scan_file(source_file, repo_root=tmp_path)
    categories = {finding.category for finding in findings}

    assert "RAW_THREAD" not in categories
    assert "RAW_TIMER_THREAD" not in categories
    assert "EXECUTOR_SUBMIT" not in categories
    assert "SYNC_INVOKE_IN_ASYNC" not in categories
    assert "ASYNC_INVOKE_IN_SYNC" not in categories


def test_scan_file_uses_import_evidence_for_thread_and_executor_aliases(tmp_path):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        from concurrent.futures import ThreadPoolExecutor as Pool
        from threading import Thread as WorkerThread, Timer

        def sync_entry():
            pool = Pool(max_workers=1)
            pool.submit(str, "x")
            WorkerThread(target=sync_entry).start()
            Timer(1, sync_entry).start()
        """,
    )

    findings = detector.scan_file(source_file, repo_root=tmp_path)
    categories = {finding.category for finding in findings}

    assert "THREAD_POOL" in categories
    assert "EXECUTOR_SUBMIT" in categories
    assert "RAW_THREAD" in categories
    assert "RAW_TIMER_THREAD" in categories


def test_scan_paths_ignores_virtualenv_like_directories(tmp_path):
    scanned_file = _write_python(
        tmp_path / "app.py",
        """
        import asyncio

        def main():
            return asyncio.run(asyncio.sleep(0))
        """,
    )
    ignored_dir = tmp_path / ".venv"
    ignored_dir.mkdir()
    _write_python(
        ignored_dir / "ignored.py",
        """
        import threading

        thread = threading.Thread(target=lambda: None)
        """,
    )

    findings = detector.scan_paths([tmp_path], repo_root=tmp_path)

    assert any(finding.path == scanned_file.name for finding in findings)
    assert all(".venv" not in finding.path for finding in findings)


def test_json_output_and_min_severity_filter(tmp_path, capsys):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        import asyncio

        async def handler(model):
            await asyncio.to_thread(str, "x")
            model.invoke("blocking")
        """,
    )

    exit_code = detector.main(["--format", "json", "--min-severity", "WARN", str(source_file)])

    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    categories = {finding["category"] for finding in payload["static_findings"]}
    assert categories == {"SYNC_INVOKE_IN_ASYNC"}
    assert payload["schema_version"] == 1
    assert payload["summary"]["static_findings"] == 1
    assert payload["runtime"] is None


def test_summary_output_is_concise_and_grouped_by_boundary_kind(tmp_path, capsys):
    source_file = _write_python(
        tmp_path / "sample.py",
        """
        import asyncio
        import anyio

        async def handler():
            await asyncio.to_thread(str, "x")
            await anyio.to_thread.run_sync(str, "y")
        """,
    )

    exit_code = detector.main(["--format", "summary", str(source_file)])

    assert exit_code == 0
    output = capsys.readouterr().out
    assert "Thread-boundary inventory: 2 static findings" in output
    assert "asyncio_default_executor: 1" in output
    assert "anyio_worker_thread: 1" in output
    assert "code:" not in output


def _sync_tool(value: str) -> str:
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _sync_tool).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:47d3ed8bb4c81e6c371e4a1c008100187afbece6b921269c5ad26c98c34115ff'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:47d3ed8bb4c81e6c371e4a1c008100187afbece6b921269c5ad26c98c34115ff', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_detect_thread_boundaries.py', 'line': 361, 'function': '_sync_tool'}, 'file': 'backend/tests/test_detect_thread_boundaries.py', 'line': 361, 'function': '_sync_tool', 'agent_name': '_sync_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value


async def _async_tool(value: str) -> str:
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _async_tool).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7d84677b6c6139e495392ec74ad76fe16c369362aa464cf3570d49d6ef50fdc5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7d84677b6c6139e495392ec74ad76fe16c369362aa464cf3570d49d6ef50fdc5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_detect_thread_boundaries.py', 'line': 365, 'function': '_async_tool'}, 'file': 'backend/tests/test_detect_thread_boundaries.py', 'line': 365, 'function': '_async_tool', 'agent_name': '_async_tool', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        value = await _gr_client.aenforce(_gr_site, value, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return value


class _SyncFallbackModel(BaseChatModel):
    @property
    def _llm_type(self) -> str:
        return "sync-fallback"

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):
        return ChatResult(generations=[ChatGeneration(message=AIMessage(content="ok"))])


class _NativeAsyncModel(_SyncFallbackModel):
    async def _agenerate(self, messages, stop=None, run_manager=None, **kwargs):
        return self._generate(messages, stop=stop, run_manager=None, **kwargs)

    async def _astream(self, messages, stop=None, run_manager=None, **kwargs):
        if False:
            yield


def test_runtime_inventory_identifies_tool_and_model_fallbacks_without_invocation():
    sync_tool = StructuredTool.from_function(
        func=_sync_tool,
        name="sync_tool",
        description="sync",
    )
    async_tool = StructuredTool.from_function(
        coroutine=_async_tool,
        name="async_tool",
        description="async",
    )

    inventory = detector.inspect_runtime_components(
        tools=[sync_tool, async_tool],
        models=[("sync-model", _SyncFallbackModel), ("async-model", _NativeAsyncModel)],
    )

    assert [(tool.name, tool.async_requires_default_executor) for tool in inventory.tools] == [
        ("sync_tool", True),
        ("async_tool", False),
    ]
    assert inventory.tools[0].synchronous_function.endswith("._sync_tool")
    assert inventory.tools[0].async_coroutine is None
    assert inventory.tools[1].async_coroutine.endswith("._async_tool")
    assert [(model.name, model.agenerate_overridden, model.astream_overridden) for model in inventory.models] == [
        ("sync-model", False, False),
        ("async-model", True, True),
    ]
    assert inventory.models[0].inherits_base_chat_model_executor_fallback is True
    assert inventory.models[1].inherits_base_chat_model_executor_fallback is False


@dataclass
class _ConfiguredTool:
    name: str
    use: str


@dataclass
class _ConfiguredModel:
    name: str
    use: str


@dataclass
class _ConfiguredComponents:
    tools: list[_ConfiguredTool]
    models: list[_ConfiguredModel]


def test_configured_runtime_inventory_resolves_symbols_but_never_invokes_them():
    calls: list[tuple[str, str]] = []
    sync_tool = StructuredTool.from_function(
        func=_sync_tool,
        name="resolved_tool",
        description="sync",
    )

    def resolve_tool(path, expected_type):
        calls.append(("tool", path))
        return sync_tool

    def resolve_model(path, base_class):
        calls.append(("model", path))
        return _SyncFallbackModel

    config = _ConfiguredComponents(
        tools=[_ConfiguredTool(name="configured-tool", use="package.tools:tool")],
        models=[_ConfiguredModel(name="configured-model", use="package.models:Model")],
    )

    inventory = detector.inspect_configured_components(
        config,
        resolve_tool=resolve_tool,
        resolve_model=resolve_model,
    )

    assert calls == [
        ("tool", "package.tools:tool"),
        ("model", "package.models:Model"),
    ]
    assert inventory.tools[0].configured_name == "configured-tool"
    assert inventory.models[0].name == "configured-model"
    assert inventory.unresolved == []


def test_parse_errors_are_reported_as_findings(tmp_path):
    source_file = _write_python(
        tmp_path / "broken.py",
        """
        def broken(:
            pass
        """,
    )

    findings = detector.scan_file(source_file, repo_root=tmp_path)

    assert len(findings) == 1
    assert findings[0].category == "PARSE_ERROR"
    assert findings[0].severity == "WARN"
    assert findings[0].column == 11
    assert f"{source_file.name}:1:12" in detector.format_text(findings)
