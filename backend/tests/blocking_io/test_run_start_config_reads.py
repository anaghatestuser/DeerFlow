"""Regression anchors: starting a run must read the live config off the loop.

``start_run`` needs the hot-reloaded ``AppConfig`` for the run context, the
recursion limits, the model allowlist and the approval switch. Each inline
``get_app_config()`` stats and hashes ``config.yaml`` and
``extensions_config.json`` and reparses them after an edit, so the run start
builds its context, and with it one config snapshot, in a worker and reuses it.
Run inputs and scheduled dispatch, which start or feed runs, are covered too.

The runs go through the real host → ``start_run`` → worker path against real
config files, and assert values only the file on disk provides (the recursion
limit, the model allowlist), so an anchor cannot pass because the read was
skipped.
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


import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
import pytest_asyncio
from blockbuster import BlockingError
from deerflow_extension_api.agent_runs import AgentRunError
from test_extension_agent_runs import host, runtime  # noqa: F401  (fixtures)

import app.gateway.services as services  # the runtime fixture imports it lazily; import before the gate
from deerflow.config.app_config import get_app_config, reset_app_config
from deerflow.config.extensions_config import reset_extensions_config

pytestmark = pytest.mark.asyncio

_CONFIG_YAML = """sandbox:
  use: deerflow.sandbox.local:LocalSandboxProvider
recursion_limit: 37
scheduler:
  recursion_limit: 23
models:
  - name: allowed
    use: langchain_openai:ChatOpenAI
    model: allowed
"""


def _write_configs(directory: Path) -> tuple[Path, Path]:
    config_path = directory / "config.yaml"
    extensions_path = directory / "extensions_config.json"
    config_path.write_text(_CONFIG_YAML, encoding="utf-8")
    _lineaje_payload = json.dumps({"mcpServers": {}, "skills": {}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_configs).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1f92db15a3db0722d3a49d0ba1b8866fcd07f54e50db335496fcc8663c6b718d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1f92db15a3db0722d3a49d0ba1b8866fcd07f54e50db335496fcc8663c6b718d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_run_start_config_reads.py', 'line': 51, 'function': '_write_configs'}, 'file': 'backend/tests/blocking_io/test_run_start_config_reads.py', 'line': 51, 'function': '_write_configs', 'agent_name': '_write_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=51)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions_path.write_text(_lineaje_payload, encoding="utf-8")
    return config_path, extensions_path


@pytest_asyncio.fixture
async def runs(runtime, tmp_path: Path, monkeypatch: pytest.MonkeyPatch):  # noqa: F811
    config_path, extensions_path = await asyncio.to_thread(_write_configs, tmp_path)
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    # Replace the fixture's injected config with the files on disk, and load
    # them once off the loop: each run start then pays the per-call revalidation.
    reset_app_config()
    reset_extensions_config()
    await asyncio.to_thread(get_app_config)
    built: list[dict] = []
    build_run_config = services.build_run_config

    def recording_build_run_config(*args, **kwargs):
        built.append(build_run_config(*args, **kwargs))
        return built[-1]

    monkeypatch.setattr(services, "build_run_config", recording_build_run_config)
    agent_runs, _, _, entered, _ = runtime
    try:
        yield agent_runs, built, entered
    finally:
        reset_extensions_config()


async def _start(agent_runs, thread_id: str, **kwargs) -> None:
    thread = await agent_runs.create_thread(thread_id=thread_id)
    run = await agent_runs.start(thread_id=thread, input={"messages": [{"role": "user", "content": "hi"}]}, **kwargs)
    assert (await agent_runs.wait(thread_id=thread, run_id=run.run_id, timeout=5)).status == "success"


async def test_run_start_reads_the_config_off_the_loop(runs) -> None:
    agent_runs, built, _ = runs
    await _start(agent_runs, "config-read-plain")

    assert {config["recursion_limit"] for config in built} == {37}


async def test_run_start_with_a_model_reads_the_allowlist_off_the_loop(runs) -> None:
    agent_runs, built, _ = runs
    await _start(agent_runs, "config-read-model", context={"model_name": "allowed"})
    assert {config["recursion_limit"] for config in built} == {37}

    thread = await agent_runs.create_thread(thread_id="config-read-unknown-model")
    with pytest.raises(AgentRunError) as rejected:
        await agent_runs.start(thread_id=thread, input={"messages": [{"role": "user", "content": "hi"}]}, context={"model_name": "missing"})
    assert rejected.value.status_code == 400


async def test_resuming_a_paused_run_reads_the_config_off_the_loop(runs) -> None:
    agent_runs, built, _ = runs
    thread = await agent_runs.create_thread(thread_id="config-read-resume")
    first = await agent_runs.start(thread_id=thread, input={"messages": [{"role": "user", "content": "approve"}]})
    assert (await agent_runs.wait(thread_id=thread, run_id=first.run_id, timeout=5)).status == "waiting_for_input"

    resumed = await agent_runs.resume(thread_id=thread, resume="yes")
    assert (await agent_runs.wait(thread_id=thread, run_id=resumed.run_id, timeout=5)).status == "success"
    assert {config["recursion_limit"] for config in built} == {37}


async def test_run_input_submission_does_not_load_the_config_on_the_loop(runs) -> None:
    agent_runs, _, entered = runs
    thread = await agent_runs.create_thread(thread_id="config-read-input")
    run = await agent_runs.start(thread_id=thread, input={"messages": [{"role": "user", "content": "wait"}]})
    await asyncio.wait_for(entered.wait(), timeout=5)

    # Loading the config inline in the capability check surfaces as a 503.
    accepted = await agent_runs.send_input(thread_id=thread, run_id=run.run_id, text="more", mode="queue", request_id="one")
    assert accepted["status"] == "pending"
    assert accepted["target_run_id"] == run.run_id
    await agent_runs.cancel(thread_id=thread, run_id=run.run_id)


async def test_scheduled_dispatch_reads_the_recursion_limit_off_the_loop(runs, monkeypatch: pytest.MonkeyPatch) -> None:
    captured: list[dict] = []

    async def fake_start_run(body, thread_id, request, **_kwargs):
        captured.append(body.config)
        return SimpleNamespace(run_id="run-1", thread_id=thread_id)

    monkeypatch.setattr(services, "start_run", fake_start_run)
    await services.launch_scheduled_thread_run(
        thread_id="scheduled-thread",
        assistant_id="lead_agent",
        prompt="Run in background",
        app=SimpleNamespace(state=SimpleNamespace()),
        owner_user_id="user-1",
    )

    assert captured == [{"recursion_limit": 23}]


async def test_blocking_probe_inline_run_config_read_actually_trips_the_gate(runs) -> None:
    """Meta-check: loading the same config inline on the loop is caught by the gate."""
    with pytest.raises(BlockingError):
        get_app_config()
