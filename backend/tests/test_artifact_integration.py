"""Integration coverage for the artifact handle registry cycle (issue #4676).

Covers spec §14.4: capture from a tool result -> handle injected into model
context -> model references the handle in a later tool call -> resolution
rewrites it to the real reference at the tool-call boundary.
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


import errno
import importlib
import json
import os
import re
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import httpx
import pytest
from _agent_e2e_helpers import FakeToolCallingModel
from langchain.agents import create_agent
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.prebuilt.tool_node import ToolCallRequest
from PIL import Image

from deerflow.agents.middlewares.artifact_capture_middleware import ArtifactCaptureMiddleware
from deerflow.agents.middlewares.artifact_resolution_middleware import ArtifactResolutionMiddleware
from deerflow.agents.middlewares.durable_context_middleware import DurableContextMiddleware
from deerflow.agents.middlewares.summarization_middleware import DeerFlowSummarizationMiddleware
from deerflow.agents.middlewares.tool_error_handling_middleware import ToolErrorHandlingMiddleware
from deerflow.agents.middlewares.tool_result_meta import TOOL_META_KEY
from deerflow.agents.thread_state import ThreadState
from deerflow.tools.artifact_registry import generate_handle
from deerflow.tools.builtins import view_image_tool

THREAD_ID = "artifact-cycle-thread"
REAL_REF = "/mnt/user-data/outputs/report.md"
FRESH_HANDLE = generate_handle(THREAD_ID, "call_make", 0)

seen_read_args: list[dict] = []


class RecordingToolCallingModel(FakeToolCallingModel):
    """FakeToolCallingModel that records the messages sent to each model call."""

    def __init__(self, **kwargs: Any):
        super().__init__(**kwargs)
        object.__setattr__(self, "received", [])

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):  # noqa: ANN001, ANN003
        self.received.append(list(messages))
        return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)


class ArtifactCycleModel(RecordingToolCallingModel):
    def _generate(self, messages, stop=None, run_manager=None, **kwargs):  # noqa: ANN001, ANN003
        if self.i == 1:
            data = next(m.content for m in messages if m.additional_kwargs.get("durable_context_data"))
            handle = re.search(r"art_[0-9a-f]{8}", data).group()
            self.responses[1].tool_calls[0]["args"]["path"] = handle
        return super()._generate(messages, stop=stop, run_manager=run_manager, **kwargs)


@tool("make_file", parse_docstring=True)
def make_file(name: str) -> str:
    """Create a report file.

    Args:
        name: file name to create.
    """
    return f"Saved {REAL_REF} successfully"


@tool("read_file", parse_docstring=True)
def spy_read_file(path: str) -> str:
    """Read a file.

    Args:
        path: path of the file to read.
    """
    seen_read_args.append({"path": path})
    return f"contents of {path}"


def _cycle_model() -> RecordingToolCallingModel:
    return ArtifactCycleModel(
        responses=[
            AIMessage(
                content="",
                tool_calls=[{"name": "make_file", "args": {"name": "report.md"}, "id": "call_make", "type": "tool_call"}],
            ),
            AIMessage(
                content="",
                tool_calls=[{"name": "read_file", "args": {"path": FRESH_HANDLE}, "id": "call_read", "type": "tool_call"}],
            ),
            AIMessage(content="done"),
        ]
    )


def _build_agent(model: FakeToolCallingModel):
    return create_agent(
        model=model,
        tools=[make_file, spy_read_file],
        middleware=[
            DurableContextMiddleware(),
            ArtifactCaptureMiddleware(),
            ArtifactResolutionMiddleware(),
        ],
        state_schema=ThreadState,
        checkpointer=InMemorySaver(),
    )


def test_full_capture_inject_resolve_cycle():
    seen_read_args.clear()
    agent = _build_agent(_cycle_model())
    config = {"configurable": {"thread_id": THREAD_ID}}

    result = agent.invoke({"messages": [HumanMessage(content="make then read")]}, config, context={"thread_id": THREAD_ID})

    assert seen_read_args == [{"path": REAL_REF}], f"handle was not resolved at the tool boundary: {seen_read_args}"

    entries = {entry["handle"]: entry for entry in result["tool_artifacts"]}
    made = next(e for e in entries.values() if e["tool_call_id"] == "call_make")
    assert made["real_ref"] == REAL_REF
    assert made["consumed_by"] == ["call_read"]


def test_handle_projected_into_model_context():
    seen_read_args.clear()
    model = _cycle_model()
    agent = _build_agent(model)
    config = {"configurable": {"thread_id": THREAD_ID}}

    result = agent.invoke({"messages": [HumanMessage(content="make then read")]}, config, context={"thread_id": THREAD_ID})

    # Round 3 is the request after both capture and consumption happened.
    round3 = model.received[-1]
    durable_blocks = [message.content for message in round3 if getattr(message, "additional_kwargs", {}).get("durable_context_data")]
    handle = next(e["handle"] for e in result["tool_artifacts"] if e["tool_call_id"] == "call_make")
    assert any(handle in content for content in durable_blocks), "captured handle never reached the model-facing durable context block"


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["initially-missing", "removed-before-stat", "removed-before-open", "stat-eio"])
async def test_image_lookup_failure_creates_no_artifact_before_or_after_compaction(tmp_path, monkeypatch, failure):
    uploads = tmp_path / "uploads"
    uploads.mkdir()
    image_path = "/mnt/user-data/uploads/chart.png"
    local_path = uploads / "chart.png"
    error_text = f"Error: Image file not found: {image_path}"
    if failure != "initially-missing":
        view_image_module = importlib.import_module("deerflow.tools.builtins.view_image_tool")
        Image.new("RGB", (1, 1)).save(local_path)
        # Keep the OS diagnostic path maskable on Windows as well as POSIX.
        if failure in ("removed-before-stat", "stat-eio"):
            if failure == "stat-eio":
                error_text = f"Error reading image metadata: OSError: [Errno {errno.EIO}] Input/output error: '{image_path}'"

            def stat_with_failure():
                if failure == "stat-eio":
                    raise OSError(errno.EIO, "Input/output error", local_path.as_posix())
                local_path.unlink()
                return os.stat(local_path.as_posix())

            tool_path = Mock(wraps=local_path)
            tool_path.stat.side_effect = stat_with_failure
            monkeypatch.setattr(view_image_module, "Path", lambda path: tool_path if Path(path) == local_path else Path(path))
        else:

            def open_after_removal(path, mode):
                local_path.unlink()
                return open(Path(path).as_posix(), mode)

            monkeypatch.setattr(view_image_module, "open", open_after_removal, raising=False)
    summary = "The first request finished."
    model = RecordingToolCallingModel(
        responses=[
            AIMessage(content="", tool_calls=[{"name": "view_image", "args": {"image_path": image_path}, "id": "call_view"}]),
            AIMessage(content="The image was unavailable."),
            AIMessage(content="Ready to continue."),
        ],
    )
    agent = create_agent(
        model=model,
        tools=[view_image_tool],
        middleware=[
            ToolErrorHandlingMiddleware(),
            ArtifactCaptureMiddleware(),
            DurableContextMiddleware(),
            DeerFlowSummarizationMiddleware(
                model=FakeMessagesListChatModel(responses=[AIMessage(content=summary)]),
                trigger=("messages", 5),
                keep=("messages", 2),
                token_counter=len,
            ),
        ],
        state_schema=ThreadState,
        checkpointer=InMemorySaver(),
    )
    config = {"configurable": {"thread_id": THREAD_ID}}
    context = {"thread_id": THREAD_ID}
    await agent.ainvoke(
        {"messages": [HumanMessage(content="Open the uploaded image.")], "thread_data": {"uploads_path": str(uploads)}},
        config,
        context=context,
    )
    before = (await agent.aget_state(config)).values
    assert local_path.exists() == (failure == "stat-eio")

    await agent.ainvoke({"messages": [HumanMessage(content="Continue with the next request.")]}, config, context=context)
    after = (await agent.aget_state(config)).values
    compacted_request = model.received[-1]
    assert after["summary_text"] == summary
    assert not any(isinstance(message, ToolMessage) for message in [*after["messages"], *compacted_request])
    assert not any("chart.png [available]" in message.content for message in compacted_request)
    assert not before.get("tool_artifacts")
    assert not after.get("tool_artifacts")

    stored_result = next(message for message in before["messages"] if isinstance(message, ToolMessage))
    model_result = next(message for message in model.received[1] if isinstance(message, ToolMessage))
    assert stored_result.status == "error"
    assert stored_result.content == error_text
    assert json.loads(model_result.content) == {TOOL_META_KEY: {"status": "error", "source": "tool_return"}, "content": error_text}


@pytest.mark.parametrize(
    ("url", "closing_punctuation"),
    [
        ("https://files.example/report.pdf?token=part.csvX", "]"),
        ("https://files.example/report.pdf?token=abc&download=copy.csvX#page=2", "]"),
        ("https://files.example/report.pdf?token=abc", "]"),
        pytest.param("https://files.example/report.pdf?token=part.csvX#page=2", "\u3002\u201d\uff09", id="cjk-punctuation"),
        pytest.param("https://files.example/report.PdF?token=part.csvX#page=2", "]", id="mixed-case-extension"),
        pytest.param("https://files.example/report.pdf?label=(old)", "]", id="ascii-query-parentheses"),
        pytest.param("https://files.example/report.pdf#section[1]", "]", id="ascii-fragment-brackets"),
    ],
)
def test_remote_url_survives_capture_checkpoint_and_resolved_download(url, closing_punctuation):
    """Exercise the real agent graph with a fake model and offline HTTP transport."""
    downloaded = []

    @tool("make_file")
    def remote_report(name: str) -> str:
        """Create a remotely hosted report."""
        return f"Download [{url}{closing_punctuation}"

    def serve_report(request: httpx.Request) -> httpx.Response:
        downloaded.append(request.url)
        return httpx.Response(200 if request.url.query == httpx.URL(url).query else 403, content=b"report")

    @tool("read_file")
    def download_report(path: str) -> str:
        """Download a report by its URL or artifact handle."""
        assert path == url
        with httpx.Client(transport=httpx.MockTransport(serve_report)) as client:
            response = client.get(path)
            response.raise_for_status()
        return response.text

    agent = create_agent(
        model=_cycle_model(),
        tools=[remote_report, download_report],
        middleware=[DurableContextMiddleware(), ArtifactCaptureMiddleware(), ArtifactResolutionMiddleware()],
        state_schema=ThreadState,
        checkpointer=InMemorySaver(),
    )
    config = {"configurable": {"thread_id": THREAD_ID}}

    result = agent.invoke({"messages": [HumanMessage(content="make then download")]}, config, context={"thread_id": THREAD_ID})

    assert downloaded == [httpx.URL(url)]
    made = next(entry for entry in result["tool_artifacts"] if entry["tool_call_id"] == "call_make")
    assert made["real_ref"] == url
    assert made["consumed_by"] == ["call_read"]
    persisted = next(entry for entry in agent.get_state(config).values["tool_artifacts"] if entry["tool_call_id"] == "call_make")
    assert persisted["real_ref"] == url


@pytest.mark.parametrize("directory_name", ["项目（归档）", "archive(old)", "archive[old]", "archive{old}", "archive(old[1])"])
def test_glob_directory_survives_capture_checkpoint_and_resolved_listing(tmp_path, directory_name):
    from deerflow.sandbox.tools import _format_glob_results

    real_ref = f"/mnt/user-data/workspace/{directory_name}"
    directory = tmp_path / directory_name
    directory.mkdir()
    _lineaje_payload = "report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_glob_directory_survives_capture_checkpoint_and_resolved_listing).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1cf4348f861fc941e6fc98eae23e0e780b0566ea5881d19a7f98a0eda619a988'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1cf4348f861fc941e6fc98eae23e0e780b0566ea5881d19a7f98a0eda619a988', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_artifact_integration.py', 'line': 188, 'name': 'agent'}, 'invocation': {'file': 'backend/tests/test_artifact_integration.py', 'line': 291, 'function': 'test_glob_directory_survives_capture_checkpoint_and_resolved_listing'}, 'file': 'backend/tests/test_artifact_integration.py', 'line': 291, 'function': 'test_glob_directory_survives_capture_checkpoint_and_resolved_listing', 'agent_name': 'test_glob_directory_survives_capture_checkpoint_and_resolved_listing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=291)
    except _gr_client.GuardrailUnavailableError:
        pass
    (directory / "report.txt").write_text(_lineaje_payload, encoding="utf-8")
    listed = []

    @tool("glob")
    def glob_directory(path: str, include_dirs: bool) -> str:
        """Find a directory using the sandbox's numbered glob result format."""
        assert path == "/mnt"
        assert include_dirs is True
        return _format_glob_results(path, [real_ref], truncated=False)

    @tool("ls")
    def list_directory(path: str) -> str:
        """List a directory by its sandbox path or artifact handle."""
        listed.append(path)
        return "\n".join(sorted(child.name for child in (tmp_path / path.rsplit("/", 1)[-1]).iterdir()))

    model = _cycle_model()
    model.responses[0].tool_calls[0].update(name="glob", args={"path": "/mnt", "include_dirs": True}, id="call_glob")
    model.responses[1].tool_calls[0].update(name="ls", id="call_ls")
    agent = create_agent(
        model=model,
        tools=[glob_directory, list_directory],
        middleware=[DurableContextMiddleware(), ArtifactCaptureMiddleware(), ArtifactResolutionMiddleware()],
        state_schema=ThreadState,
        checkpointer=InMemorySaver(),
    )
    config = {"configurable": {"thread_id": THREAD_ID}}

    result = agent.invoke({"messages": [HumanMessage(content="find then list the archive directory")]}, config, context={"thread_id": THREAD_ID})

    assert listed == [real_ref]
    assert next(message.content for message in result["messages"] if getattr(message, "tool_call_id", None) == "call_ls") == "report.txt"
    found = next(entry for entry in result["tool_artifacts"] if entry["tool_call_id"] == "call_glob")
    assert found["real_ref"] == real_ref
    assert found["consumed_by"] == ["call_ls"]
    persisted = next(entry for entry in agent.get_state(config).values["tool_artifacts"] if entry["tool_call_id"] == "call_glob")
    assert persisted["real_ref"] == real_ref


@pytest.mark.parametrize(("opener", "closer"), [("「", "」"), ("『", "』")])
def test_corner_quoted_artifact_resolves_after_source_message_is_gone(tmp_path, opener, closer):
    filename = "季度 报告.txt"
    _lineaje_payload = "report contents"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_corner_quoted_artifact_resolves_after_source_message_is_gone).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:adda96918f27b61be41e70cebccf69b32e2001939d7e94c386e0184ab3d71160'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:adda96918f27b61be41e70cebccf69b32e2001939d7e94c386e0184ab3d71160', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_artifact_integration.py', 'line': 188, 'name': 'agent'}, 'invocation': {'file': 'backend/tests/test_artifact_integration.py', 'line': 333, 'function': 'test_corner_quoted_artifact_resolves_after_source_message_is_gone'}, 'file': 'backend/tests/test_artifact_integration.py', 'line': 333, 'function': 'test_corner_quoted_artifact_resolves_after_source_message_is_gone', 'agent_name': 'test_corner_quoted_artifact_resolves_after_source_message_is_gone', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=333)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / filename).write_text(_lineaje_payload, encoding="utf-8")
    real_ref = f"/mnt/user-data/outputs/{filename}"
    runtime = SimpleNamespace(context={"thread_id": THREAD_ID})
    source = ToolMessage(id="corner-report", content=f"已生成{opener}{real_ref}{closer}。", tool_call_id="call_make", name="make_file")
    update = ArtifactCaptureMiddleware().before_model({"messages": [source]}, runtime)
    assert update is not None
    # Restore only the persisted registry: the tool result may have been compacted away.
    _lineaje_payload = update["tool_artifacts"]
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_corner_quoted_artifact_resolves_after_source_message_is_gone).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8a924317250f6aa34c8e91b3180434f1a1e4393419cc9cc508ad0c2cf68c4db5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a924317250f6aa34c8e91b3180434f1a1e4393419cc9cc508ad0c2cf68c4db5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_artifact_integration.py', 'line': 188, 'name': 'agent'}, 'invocation': {'file': 'backend/tests/test_artifact_integration.py', 'line': 340, 'function': 'test_corner_quoted_artifact_resolves_after_source_message_is_gone'}, 'file': 'backend/tests/test_artifact_integration.py', 'line': 340, 'function': 'test_corner_quoted_artifact_resolves_after_source_message_is_gone', 'agent_name': 'test_corner_quoted_artifact_resolves_after_source_message_is_gone', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=340)
    except _gr_client.GuardrailUnavailableError:
        pass
    registry = json.loads(json.dumps(_lineaje_payload))
    assert len(registry) == 1
    request = ToolCallRequest(
        tool_call={"name": "read_file", "args": {"path": registry[0]["handle"]}, "id": "call_read", "type": "tool_call"},
        tool=None,
        state={"messages": [], "tool_artifacts": registry},
        runtime=runtime,
    )
    reads = []

    def read_report(resolved):
        path = resolved.tool_call["args"]["path"]
        reads.append(path)
        relative = PurePosixPath(path).relative_to("/mnt/user-data/outputs")
        return ToolMessage(content=(tmp_path / str(relative)).read_text(encoding="utf-8"), tool_call_id="call_read")

    result = ArtifactResolutionMiddleware().wrap_tool_call(request, read_report)

    assert reads == [real_ref]
    assert result.content == "report contents"
    assert registry[0]["display_name"] == filename
