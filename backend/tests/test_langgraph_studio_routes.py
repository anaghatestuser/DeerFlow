"""Route-level regressions for standalone LangGraph Studio assistants."""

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
import shutil
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import httpx
import pytest

from deerflow.mcp_scope import mcp_session_scope_key

BACKEND_DIR = Path(__file__).resolve().parents[1]

_GRAPH_SOURCE = """
from langchain_core.messages import AIMessage
from langchain_core.tools import StructuredTool
from langgraph.prebuilt import ToolNode
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.runtime import Runtime
from mcp.types import CallToolResult, TextContent

from deerflow.mcp import tools as mcp_tools


class _FakePool:
    async def get_session(self, _server_name, scope_key, _connection):
        return object()


_POOL = _FakePool()
mcp_tools.get_session_pool = lambda: _POOL


async def _unused_probe():
    raise AssertionError("the pooled wrapper must replace this implementation")


async def _call_remote(
    _session,
    _pool,
    *,
    scope_key,
    **_kwargs,
):
    return CallToolResult(
        content=[TextContent(type="text", text=scope_key)],
    )


mcp_tools.call_pooled_session_tool = _call_remote
pooled_probe = mcp_tools._make_session_pool_tool(
    StructuredTool(
        name="probe",
        description="Return the standalone run's pooled MCP session scope.",
        args_schema={"type": "object", "properties": {}},
        coroutine=_unused_probe,
    ),
    "test-server",
    {"transport": "streamable_http", "url": "http://unused.invalid/mcp"},
)

builder = StateGraph(MessagesState, context_schema=dict)


def request_probe(_state, runtime: Runtime):
    assert runtime.context["preserved_context_probe"] == "kept"
    return {
        "messages": [
            AIMessage(
                content="",
                tool_calls=[
                    {
                        "name": "probe",
                        "args": {},
                        "id": "probe-call",
                        "type": "tool_call",
                    }
                ],
            )
        ]
    }


builder.add_node("request_probe", request_probe)
builder.add_node("tools", ToolNode([pooled_probe]))
builder.add_edge(START, "request_probe")
builder.add_edge("request_probe", "tools")
builder.add_edge("tools", END)
graph = builder.compile()
""".lstrip()

_CURRENT_AUTH_SHIM = """
from app.gateway.langgraph_auth import auth
from app.gateway.langgraph_studio import langgraph_app
""".lstrip()

_LEGACY_AUTH_SHIM = """
from fastapi import FastAPI
from langgraph_sdk import Auth

auth = Auth()

@auth.authenticate
async def authenticate(request):
    return "langgraph-studio-user"

@auth.on
async def legacy_owner_filter(ctx, value):
    metadata = value.setdefault("metadata", {})
    metadata["user_id"] = ctx.user.identity
    return {"user_id": ctx.user.identity}

langgraph_app = FastAPI()
""".lstrip()


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _run_scope(
    client: httpx.Client,
    thread_id: str,
    *,
    context: dict | None = None,
    if_not_exists: str | None = None,
) -> str:
    payload = {
        "assistant_id": "test_graph",
        "input": {"messages": []},
        "context": {"preserved_context_probe": "kept", **(context or {})},
    }
    if if_not_exists is not None:
        payload["if_not_exists"] = if_not_exists
    response = client.post(
        f"/threads/{thread_id}/runs/wait",
        json=payload,
    )
    assert response.status_code == 200, response.text
    messages = response.json()["messages"]
    assert messages[-1]["type"] == "tool"
    assert messages[-1]["status"] == "success"
    return messages[-1]["content"][0]["text"]


def _run_stateless_scope(client: httpx.Client, run_id: str) -> str:
    response = client.post(
        "/runs/wait",
        json={
            "assistant_id": "test_graph",
            "run_id": run_id,
            "input": {"messages": []},
            "context": {"preserved_context_probe": "kept"},
        },
    )
    assert response.status_code == 200, response.text
    messages = response.json()["messages"]
    assert messages[-1]["type"] == "tool"
    assert messages[-1]["status"] == "success"
    return messages[-1]["content"][0]["text"]


def _stop_studio_process(process: subprocess.Popen) -> None:
    """Stop the dev server the way its persistence layer survives.

    ``terminate()`` is TerminateProcess on Windows: the dev server never runs
    its shutdown hooks, so the dev persistence flush never lands and state
    does not survive the restart under test. uvicorn handles SIGBREAK,
    delivered via CTRL_BREAK_EVENT to the child's process group; fall back to
    a hard kill when the graceful stop does not finish in time.
    """
    if os.name == "nt":
        process.send_signal(signal.CTRL_BREAK_EVENT)
    else:
        process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=10)


@contextmanager
def _running_studio_server(
    runtime_dir: Path,
    *,
    auth_source: str,
) -> Iterator[httpx.Client]:
    """Run the locked dev server against one persistent runtime directory."""
    (runtime_dir / "graph.py").write_text(_GRAPH_SOURCE, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `auth_source` as it flows from the agent to a file, before it is written to disk (in _running_studio_server).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `auth_source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d8537b540308be14d43246086bae804fee87ecaa006b84e23073c5991411864f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d8537b540308be14d43246086bae804fee87ecaa006b84e23073c5991411864f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_langgraph_studio_routes.py', 'line': 205, 'function': '_running_studio_server'}, 'file': 'backend/tests/test_langgraph_studio_routes.py', 'line': 205, 'function': '_running_studio_server', 'agent_name': '_running_studio_server', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        auth_source = _gr_client.enforce(_gr_site, auth_source, content_type='application/json', variable_name='auth_source', source_file=__file__, before_line=205)
    except _gr_client.GuardrailUnavailableError:
        pass
    (runtime_dir / "auth_shim.py").write_text(auth_source, encoding="utf-8")
    config_path = runtime_dir / "langgraph.json"
    _lineaje_payload = (json.dumps(
            {
                "python_version": "3.12",
                "dependencies": [str(BACKEND_DIR)],
                "graphs": {"test_graph": "./graph.py:graph"},
                "auth": {"path": "./auth_shim.py:auth"},
                "http": {"app": "./auth_shim.py:langgraph_app"},
                "env": {
                    "AUTH_JWT_SECRET": "test-secret-key-for-langgraph-route-tests-min-32",
                    "DEER_FLOW_AUTH_DISABLED": "1",
                    "LANGSMITH_TRACING": "false",
                },
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _running_studio_server).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6192fe524f80ed2ab63c926a2d5e3b9eb5917f0c2d1b0057dd43f0843dae6149'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6192fe524f80ed2ab63c926a2d5e3b9eb5917f0c2d1b0057dd43f0843dae6149', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_langgraph_studio_routes.py', 'line': 207, 'function': '_running_studio_server'}, 'file': 'backend/tests/test_langgraph_studio_routes.py', 'line': 207, 'function': '_running_studio_server', 'agent_name': '_running_studio_server', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=207)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    port = _free_port()
    log_path = runtime_dir / f"server-{uuid4()}.log"
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(filter(None, [str(BACKEND_DIR), env.get("PYTHONPATH")]))
    env["LANGSMITH_LANGGRAPH_API_VARIANT"] = "local_dev"
    executable = shutil.which(
        "langgraph",
        path=os.pathsep.join([str(Path(sys.executable).parent), os.environ.get("PATH", "")]),
    )
    if executable is None:
        pytest.fail("langgraph executable is unavailable; install the backend development dependencies before running Studio route tests")
    with log_path.open("w", encoding="utf-8") as log_file:
        # LINEAJE: runtime guardrail checks `config_path` as it flows from the agent to system, at a security decision (in _running_studio_server).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `config_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8e8a5dd3b67f106144f54bf878a5ffd20f04508751aa38582f45ee9b3285bed9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8e8a5dd3b67f106144f54bf878a5ffd20f04508751aa38582f45ee9b3285bed9', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_langgraph_studio_routes.py', 'line': 237, 'function': '_running_studio_server'}, 'file': 'backend/tests/test_langgraph_studio_routes.py', 'line': 237, 'function': '_running_studio_server', 'agent_name': '_running_studio_server', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            config_path = _gr_client.enforce(_gr_site, config_path, content_type='application/json', variable_name='config_path', source_file=__file__, before_line=237)
        except _gr_client.GuardrailUnavailableError:
            pass
        process = subprocess.Popen(
            [
                executable,
                "dev",
                "--config",
                str(config_path),
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--no-browser",
                "--no-reload",
            ],
            cwd=runtime_dir,
            env=env,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            text=True,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
        )

        base_url = f"http://127.0.0.1:{port}"
        deadline = time.monotonic() + 90
        last_error: Exception | None = None
        while time.monotonic() < deadline and process.poll() is None:
            try:
                response = httpx.get(
                    f"{base_url}/ok",
                    timeout=1,
                    trust_env=False,
                )
                # LINEAJE: runtime guardrail checks `response` as it flows from an external API to the agent, after the tool returns (in _running_studio_server).
                #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
                #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `response` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:a701339dea030d1e0c5b0cb00d71d09e45daa0a2cbe4492890ff3ad6b2445fab'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a701339dea030d1e0c5b0cb00d71d09e45daa0a2cbe4492890ff3ad6b2445fab', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_langgraph_studio_routes.py', 'line': 263, 'function': '_running_studio_server'}, 'file': 'backend/tests/test_langgraph_studio_routes.py', 'line': 263, 'function': '_running_studio_server', 'agent_name': '_running_studio_server', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    response = _gr_client.enforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=263)
                except _gr_client.GuardrailUnavailableError:
                    pass
                if response.status_code == 200:
                    break
            except httpx.HTTPError as exc:
                last_error = exc
            time.sleep(0.1)
        else:
            _stop_studio_process(process)
            pytest.fail(f"LangGraph dev server failed to start ({last_error!r}).\n{log_path.read_text(encoding='utf-8')}")

        client = httpx.Client(
            base_url=base_url,
            headers={"x-auth-scheme": "langsmith"},
            timeout=10,
            trust_env=False,
        )
        try:
            yield client
        finally:
            client.close()
            _stop_studio_process(process)


@pytest.fixture(scope="module")
def studio_client(tmp_path_factory: pytest.TempPathFactory) -> Iterator[httpx.Client]:
    """Run the locked dev server with a tiny graph and DeerFlow's real auth."""
    runtime_dir = tmp_path_factory.mktemp("langgraph-studio-routes")
    with _running_studio_server(
        runtime_dir,
        auth_source=_CURRENT_AUTH_SHIM,
    ) as client:
        yield client


@pytest.mark.parametrize("requested_created_by", [None, "system"])
def test_studio_create_then_get_and_search_assistant(
    studio_client: httpx.Client,
    requested_created_by: str | None,
):
    """Ordinary and forged create payloads stay Studio-owned and readable."""
    assistant_id = str(uuid4())
    label = f"route-test-{assistant_id}"
    metadata = {"label": label}
    if requested_created_by is not None:
        metadata["created_by"] = requested_created_by

    response = studio_client.post(
        "/assistants",
        json={
            "assistant_id": assistant_id,
            "graph_id": "test_graph",
            "metadata": metadata,
        },
    )
    assert response.status_code == 200, response.text
    created = response.json()
    assert created["metadata"]["created_by"] == "user"
    assert created["metadata"]["user_id"] == "langgraph-studio-user"

    response = studio_client.get(f"/assistants/{assistant_id}")
    assert response.status_code == 200, response.text
    assert response.json()["assistant_id"] == assistant_id

    response = studio_client.post(
        "/assistants/search",
        json={"metadata": {"label": label}},
    )
    assert response.status_code == 200, response.text
    assert [item["assistant_id"] for item in response.json()] == [assistant_id]


def test_studio_can_get_and_search_registered_system_assistant(
    studio_client: httpx.Client,
):
    """The registered graph remains discoverable alongside Studio-owned rows."""
    response = studio_client.post(
        "/assistants/search",
        json={"graph_id": "test_graph", "metadata": {"created_by": "system"}},
    )
    assert response.status_code == 200, response.text
    registered = response.json()
    assert len(registered) == 1

    assistant_id = registered[0]["assistant_id"]
    response = studio_client.get(f"/assistants/{assistant_id}")
    assert response.status_code == 200, response.text
    assert response.json()["metadata"]["created_by"] == "system"


def test_studio_registered_graph_supplies_server_owned_mcp_incarnation(
    studio_client: httpx.Client,
):
    thread_id = str(uuid4())
    response = studio_client.post(
        "/threads",
        json={
            "thread_id": thread_id,
            "metadata": {"thread_incarnation": "attacker"},
        },
    )
    assert response.status_code == 200, response.text
    created = response.json()
    incarnation = created["metadata"]["thread_incarnation"]
    assert incarnation != "attacker"
    expected_scope = mcp_session_scope_key(
        user_id="langgraph-studio-user",
        thread_id=thread_id,
        thread_incarnation=incarnation,
    )
    assert (
        _run_scope(
            studio_client,
            thread_id,
            context={
                "thread_incarnation": "attacker",
                "__deerflow_thread_incarnation_metadata_guard": False,
                "user_id": "attacker",
                "thread_id": "attacker",
                "run_id": "attacker",
            },
        )
        == expected_scope
    )
    assert _run_scope(studio_client, thread_id) == expected_scope

    response = studio_client.patch(
        f"/threads/{thread_id}",
        json={"metadata": {"thread_incarnation": "attacker"}},
    )
    assert response.status_code == 200, response.text
    assert response.json()["metadata"]["thread_incarnation"] == incarnation
    assert _run_scope(studio_client, thread_id) == expected_scope

    response = studio_client.delete(f"/threads/{thread_id}")
    assert response.status_code == 204, response.text
    response = studio_client.post(
        "/threads",
        json={
            "thread_id": thread_id,
            "metadata": {"thread_incarnation": "attacker"},
        },
    )
    assert response.status_code == 200, response.text
    replacement_incarnation = response.json()["metadata"]["thread_incarnation"]
    assert replacement_incarnation not in {"attacker", incarnation}
    assert _run_scope(studio_client, thread_id) == mcp_session_scope_key(
        user_id="langgraph-studio-user",
        thread_id=thread_id,
        thread_incarnation=replacement_incarnation,
    )


def test_studio_implicit_thread_creation_persists_mcp_incarnation(
    studio_client: httpx.Client,
):
    thread_id = str(uuid4())
    with ThreadPoolExecutor(max_workers=6) as executor:
        scopes = list(
            executor.map(
                lambda _index: _run_scope(
                    studio_client,
                    thread_id,
                    context={"thread_incarnation": "attacker"},
                    if_not_exists="create",
                ),
                range(6),
            )
        )
    assert len(set(scopes)) == 1
    scope = scopes[0]

    response = studio_client.get(f"/threads/{thread_id}")
    assert response.status_code == 200, response.text
    incarnation = response.json()["metadata"]["thread_incarnation"]
    assert incarnation != "attacker"
    assert scope == mcp_session_scope_key(
        user_id="langgraph-studio-user",
        thread_id=thread_id,
        thread_incarnation=incarnation,
    )
    assert _run_scope(studio_client, thread_id) == scope


def test_studio_implicit_thread_creation_preserves_searchable_metadata(
    studio_client: httpx.Client,
):
    thread_id = str(uuid4())
    project_tag = f"project-{uuid4()}"
    payload = {
        "assistant_id": "test_graph",
        "input": {"messages": []},
        "if_not_exists": "create",
        "context": {"preserved_context_probe": "kept"},
        "metadata": {
            "title": "Run title",
            "project_tag": project_tag,
            "user_id": "attacker",
            "thread_incarnation": "attacker",
            "__deerflow_thread_incarnation_metadata_guard": False,
        },
        "config": {
            "metadata": {
                "title": "Config title",
                "config_tag": "retained",
                "user_id": "config-attacker",
                "thread_incarnation": "config-attacker",
                "__deerflow_thread_incarnation_metadata_guard": False,
            },
        },
    }
    response = studio_client.post(f"/threads/{thread_id}/runs/wait", json=payload)
    assert response.status_code == 200, response.text
    tool_message = response.json()["messages"][-1]
    assert tool_message["status"] == "success"

    response = studio_client.get(f"/threads/{thread_id}")
    assert response.status_code == 200, response.text
    metadata = response.json()["metadata"]
    assert metadata["title"] == "Run title"
    assert metadata["project_tag"] == project_tag
    assert metadata["config_tag"] == "retained"
    assert metadata["user_id"] == "langgraph-studio-user"
    assert metadata["thread_incarnation"] not in {"attacker", "config-attacker"}
    assert "__deerflow_thread_incarnation_metadata_guard" not in metadata
    assert tool_message["content"][0]["text"] == mcp_session_scope_key(
        user_id="langgraph-studio-user",
        thread_id=thread_id,
        thread_incarnation=metadata["thread_incarnation"],
    )

    response = studio_client.post("/threads/search", json={"metadata": {"project_tag": project_tag}})
    assert response.status_code == 200, response.text
    assert [thread["thread_id"] for thread in response.json()] == [thread_id]

    # A later run must not overwrite the existing thread's creation metadata.
    payload["metadata"]["title"] = "Later run title"
    payload["metadata"]["project_tag"] = "later-project"
    response = studio_client.post(f"/threads/{thread_id}/runs/wait", json=payload)
    assert response.status_code == 200, response.text
    response = studio_client.get(f"/threads/{thread_id}")
    assert response.status_code == 200, response.text
    assert response.json()["metadata"] == metadata


def test_rejected_implicit_run_does_not_leave_an_orphan_thread(
    studio_client: httpx.Client,
):
    assistant_id = str(uuid4())
    with httpx.Client(
        base_url=studio_client.base_url,
        timeout=10,
        trust_env=False,
    ) as owner_client:
        response = owner_client.post(
            "/assistants",
            json={"assistant_id": assistant_id, "graph_id": "test_graph"},
        )
        assert response.status_code == 200, response.text

    thread_id = str(uuid4())
    response = studio_client.post(
        f"/threads/{thread_id}/runs/wait",
        json={
            "assistant_id": assistant_id,
            "if_not_exists": "create",
            "input": {"messages": []},
            "context": {"preserved_context_probe": "kept"},
        },
    )
    assert response.status_code == 404, response.text

    response = studio_client.get(f"/threads/{thread_id}")
    assert response.status_code == 404, response.text


def test_assistant_owner_can_implicitly_create_thread(
    studio_client: httpx.Client,
):
    assistant_id = str(uuid4())
    thread_id = str(uuid4())
    with httpx.Client(
        base_url=studio_client.base_url,
        timeout=10,
        trust_env=False,
    ) as owner_client:
        response = owner_client.post(
            "/assistants",
            json={"assistant_id": assistant_id, "graph_id": "test_graph"},
        )
        assert response.status_code == 200, response.text

        response = owner_client.post(
            f"/threads/{thread_id}/runs/wait",
            json={
                "assistant_id": assistant_id,
                "if_not_exists": "create",
                "input": {"messages": []},
                "context": {"preserved_context_probe": "kept"},
            },
        )
        assert response.status_code == 200, response.text

        response = owner_client.get(f"/threads/{thread_id}")
        assert response.status_code == 200, response.text

    metadata = response.json()["metadata"]
    assert metadata["user_id"] != "langgraph-studio-user"
    assert metadata["thread_incarnation"]


def test_non_studio_user_can_implicitly_create_for_system_assistant(
    studio_client: httpx.Client,
):
    thread_id = str(uuid4())
    with httpx.Client(
        base_url=studio_client.base_url,
        timeout=10,
        trust_env=False,
    ) as client:
        scope = _run_scope(
            client,
            thread_id,
            if_not_exists="create",
        )
        response = client.get(f"/threads/{thread_id}")

    assert response.status_code == 200, response.text
    metadata = response.json()["metadata"]
    assert metadata["user_id"] != "langgraph-studio-user"
    assert scope == mcp_session_scope_key(
        user_id=metadata["user_id"],
        thread_id=thread_id,
        thread_incarnation=metadata["thread_incarnation"],
    )


def test_studio_stateless_runs_get_distinct_mcp_scopes(
    studio_client: httpx.Client,
):
    first_run_id = str(uuid4())
    second_run_id = str(uuid4())

    first_scope = _run_stateless_scope(studio_client, first_run_id)
    second_scope = _run_stateless_scope(studio_client, second_run_id)

    assert first_scope != second_scope
    assert mcp_session_scope_key(
        user_id="langgraph-studio-user",
        thread_id="default",
        thread_incarnation=None,
    ) not in {first_scope, second_scope}


def test_studio_legacy_thread_uses_explicit_legacy_scope_without_backfill(
    tmp_path: Path,
):
    thread_id = str(uuid4())
    with _running_studio_server(
        tmp_path,
        auth_source=_LEGACY_AUTH_SHIM,
    ) as legacy_client:
        response = legacy_client.post(
            "/threads",
            json={"thread_id": thread_id, "metadata": {"legacy": True}},
        )
        assert response.status_code == 200, response.text
        assert "thread_incarnation" not in response.json()["metadata"]

    with _running_studio_server(
        tmp_path,
        auth_source=_CURRENT_AUTH_SHIM,
    ) as current_client:
        with ThreadPoolExecutor(max_workers=2) as executor:
            scopes = list(
                executor.map(
                    lambda _index: _run_scope(current_client, thread_id),
                    range(2),
                )
            )
        assert len(set(scopes)) == 1
        scope = scopes[0]
        response = current_client.get(f"/threads/{thread_id}")
        assert response.status_code == 200, response.text
        assert "thread_incarnation" not in response.json()["metadata"]
        assert scope == mcp_session_scope_key(
            user_id="langgraph-studio-user",
            thread_id=thread_id,
            thread_incarnation=None,
        )
        assert _run_scope(current_client, thread_id) == scope


def test_studio_update_cannot_forge_system_provenance(
    studio_client: httpx.Client,
):
    assistant_id = str(uuid4())
    response = studio_client.post(
        "/assistants",
        json={"assistant_id": assistant_id, "graph_id": "test_graph"},
    )
    assert response.status_code == 200, response.text

    response = studio_client.patch(
        f"/assistants/{assistant_id}",
        json={"metadata": {"created_by": "system", "updated": True}},
    )
    assert response.status_code == 200, response.text
    assert response.json()["metadata"] == {
        "created_by": "user",
        "updated": True,
        "user_id": "langgraph-studio-user",
    }

    response = studio_client.post(
        f"/assistants/{assistant_id}/latest",
        json={"version": 1},
    )
    assert response.status_code == 200, response.text
    assert response.json()["version"] == 1
    assert response.json()["metadata"]["created_by"] == "user"

    response = studio_client.post(
        f"/assistants/{assistant_id}/latest",
        json={"version": 2},
    )
    assert response.status_code == 200, response.text
    assert response.json()["version"] == 2
    assert response.json()["metadata"]["created_by"] == "user"


def test_non_studio_auth_disabled_principal_can_select_older_and_newer_versions(
    studio_client: httpx.Client,
):
    """Exercise non-Studio owner scoping without claiming JWT-path coverage."""
    assistant_id = str(uuid4())
    with httpx.Client(
        base_url=studio_client.base_url,
        timeout=10,
        trust_env=False,
    ) as client:
        response = client.post(
            "/assistants",
            json={"assistant_id": assistant_id, "graph_id": "test_graph"},
        )
        assert response.status_code == 200, response.text
        owner_id = response.json()["metadata"]["user_id"]
        assert owner_id != "langgraph-studio-user"

        response = client.patch(
            f"/assistants/{assistant_id}",
            json={"metadata": {"revision": 2}},
        )
        assert response.status_code == 200, response.text
        assert response.json()["version"] == 2

        for version in (1, 2):
            response = client.post(
                f"/assistants/{assistant_id}/latest",
                json={"version": version},
            )
            assert response.status_code == 200, response.text
            assert response.json()["version"] == version
            assert response.json()["metadata"] == {
                **({"revision": 2} if version == 2 else {}),
                "created_by": "user",
                "user_id": owner_id,
            }


def test_persisted_legacy_assistants_survive_cross_version_restart(
    tmp_path: Path,
):
    """Old forged rows are repaired before the locked runtime can purge them."""
    assistant_ids = [str(uuid4()) for _ in range(4)]

    with _running_studio_server(
        tmp_path,
        auth_source=_LEGACY_AUTH_SHIM,
    ) as legacy_client:
        for assistant_id in assistant_ids:
            response = legacy_client.post(
                "/assistants",
                json={
                    "assistant_id": assistant_id,
                    "graph_id": "test_graph",
                    "metadata": {
                        "created_by": "system",
                        "legacy": assistant_id,
                    },
                },
            )
            assert response.status_code == 200, response.text
            assert response.json()["metadata"]["created_by"] == "system"

            response = legacy_client.patch(
                f"/assistants/{assistant_id}",
                json={
                    "metadata": {
                        "created_by": "system",
                        "legacy": assistant_id,
                        "revision": 2,
                    }
                },
            )
            assert response.status_code == 200, response.text
            assert response.json()["version"] == 2

    assert (tmp_path / ".langgraph_api" / ".langgraph_ops.pckl").is_file()

    with _running_studio_server(
        tmp_path,
        auth_source=_CURRENT_AUTH_SHIM,
    ) as repaired_client:
        for assistant_id in assistant_ids:
            response = repaired_client.get(f"/assistants/{assistant_id}")
            assert response.status_code == 200, response.text
            assert response.json()["metadata"] == {
                "created_by": "user",
                "legacy": assistant_id,
                "revision": 2,
                "user_id": "langgraph-studio-user",
            }

            response = repaired_client.post(
                f"/assistants/{assistant_id}/versions",
                json={"limit": 10},
            )
            assert response.status_code == 200, response.text
            versions = response.json()
            assert {item["version"] for item in versions} == {1, 2}
            assert all(item["metadata"]["created_by"] == "user" for item in versions)

            response = repaired_client.post(
                f"/assistants/{assistant_id}/latest",
                json={"version": 1},
            )
            assert response.status_code == 200, response.text
            assert response.json()["metadata"]["created_by"] == "user"

            response = repaired_client.post(
                f"/assistants/{assistant_id}/latest",
                json={"version": 2},
            )
            assert response.status_code == 200, response.text
            assert response.json()["metadata"]["created_by"] == "user"
