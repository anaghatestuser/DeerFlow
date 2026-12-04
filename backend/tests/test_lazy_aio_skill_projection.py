"""Offline integration of lazy Agent skill views and AIO acquisition."""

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


import atexit
from pathlib import Path
from types import SimpleNamespace

import pytest
from langchain.tools import ToolRuntime
from langchain_core.messages import HumanMessage
from langgraph.runtime import Runtime

from deerflow.community.aio_sandbox import aio_sandbox_provider as aio_mod
from deerflow.community.aio_sandbox.local_backend import LocalContainerBackend
from deerflow.community.aio_sandbox.sandbox_info import SandboxInfo
from deerflow.config.extensions_config import ExtensionsConfig
from deerflow.config.paths import Paths
from deerflow.config.sandbox_config import SandboxConfig
from deerflow.config.skills_config import SkillsConfig
from deerflow.sandbox.middleware import SandboxMiddleware
from deerflow.sandbox.recovery import SandboxFailureEvidence, SandboxInstanceRef
from deerflow.sandbox.sandbox_provider import reset_sandbox_provider, set_sandbox_provider
from deerflow.sandbox.tools import ensure_sandbox_initialized, ensure_sandbox_initialized_async


class _RecordingContainerBackend(LocalContainerBackend):
    """Replace container I/O, retaining the provider's real mount/identity code."""

    def __init__(self) -> None:
        self._runtime = "recording"
        self.created: list[tuple[str | None, str, dict]] = []
        self.discovered: list[str] = []
        self.running: dict[str, SandboxInfo] = {}

    def discover(self, sandbox_id: str) -> SandboxInfo | None:
        self.discovered.append(sandbox_id)
        return self.running.get(sandbox_id)

    def create(self, thread_id: str | None, sandbox_id: str, **kwargs) -> SandboxInfo:
        self.created.append((thread_id, sandbox_id, kwargs))
        info = SandboxInfo(sandbox_id=sandbox_id, sandbox_url="http://sandbox.invalid")
        self.running[sandbox_id] = info
        # LINEAJE: runtime guardrail checks `info` as it flows from the agent to the user interface, before it leaves the application (in _RecordingContainerBackend.create).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `info` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e8bab61f921f4236919b3e011b32fcf9d43a23a87cb7b87878df68e9585c5353'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8bab61f921f4236919b3e011b32fcf9d43a23a87cb7b87878df68e9585c5353', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_lazy_aio_skill_projection.py', 'line': 44, 'function': '_RecordingContainerBackend.create'}, 'file': 'backend/tests/test_lazy_aio_skill_projection.py', 'line': 44, 'function': 'create', 'agent_name': '_RecordingContainerBackend', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            info = _gr_client.enforce(_gr_site, info, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return info

    def is_alive(self, info: SandboxInfo) -> bool:
        return info.sandbox_id in self.running

    def destroy(self, info: SandboxInfo) -> None:
        self.running.pop(info.sandbox_id, None)

    def is_absent(self, sandbox_id: str) -> bool:
        return sandbox_id not in self.running

    def complete_absent_teardown(self, sandbox_id: str) -> None:
        assert self.is_absent(sandbox_id)


def _write_skill(root: Path, name: str) -> None:
    target = root / name / "SKILL.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = f"---\nname: {name}\ndescription: Test skill\n---\n\n# {name}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_skill).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:953d41ae6b47f7cb3040958b7c6d5a0505b0a3427aa3052ba079d5be618656d0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:953d41ae6b47f7cb3040958b7c6d5a0505b0a3427aa3052ba079d5be618656d0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lazy_aio_skill_projection.py', 'line': 62, 'function': '_write_skill'}, 'file': 'backend/tests/test_lazy_aio_skill_projection.py', 'line': 62, 'function': '_write_skill', 'agent_name': '_write_skill', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=62)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")


@pytest.fixture
def lazy_aio_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    paths = Paths(base_dir=tmp_path / "state")
    skills_root = tmp_path / "skills"
    config = SimpleNamespace(
        sandbox=SandboxConfig(use="deerflow.community.aio_sandbox:AioSandboxProvider", idle_timeout=0),
        skills=SkillsConfig(path=str(skills_root)),
        stream_bridge=None,
    )
    extensions = ExtensionsConfig()
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
    monkeypatch.setattr("deerflow.config.paths.get_paths", lambda: paths)
    monkeypatch.setattr(aio_mod, "get_paths", lambda: paths)
    monkeypatch.setattr(aio_mod, "get_app_config", lambda: config)
    monkeypatch.setattr("deerflow.config.extensions_config.ExtensionsConfig.from_file", lambda *a, **kw: extensions)
    monkeypatch.setattr("deerflow.config.extensions_config.get_extensions_config", lambda: extensions)

    for name in ("public-allowed", "public-denied"):
        _write_skill(skills_root / "public", name)
    for name in ("custom-allowed", "custom-denied"):
        _write_skill(paths.user_custom_skills_dir("alice"), name)
    for name in ("integration-allowed", "integration-denied"):
        _write_skill(paths.integration_skills_dir() / "test-provider", name)
    _write_skill(skills_root / "custom", "legacy-denied")

    backend = _RecordingContainerBackend()
    monkeypatch.setattr(aio_mod.AioSandboxProvider, "_create_backend", lambda self: backend)
    # No daemon, signal handler, or startup orphan probe is needed for the
    # deterministic single-provider lifecycle under test.
    for method in ("_register_signal_handlers", "_reconcile_orphans", "_start_lease_renewal"):
        monkeypatch.setattr(aio_mod.AioSandboxProvider, method, lambda self: None)
    monkeypatch.setattr(aio_mod, "wait_for_sandbox_ready", lambda *a, **kw: True)

    async def ready(*args, **kwargs):
        return True

    monkeypatch.setattr(aio_mod, "wait_for_sandbox_ready_async", ready)
    provider = aio_mod.AioSandboxProvider()
    set_sandbox_provider(provider)
    try:
        yield SimpleNamespace(paths=paths, provider=provider, backend=backend)
    finally:
        try:
            provider.shutdown()
        finally:
            atexit.unregister(provider.shutdown)
            reset_sandbox_provider()


def _tool_runtime(state: dict, context: dict) -> ToolRuntime:
    return ToolRuntime(
        state=state,
        context=context,
        config={"configurable": {}},
        stream_writer=lambda _: None,
        tools=[],
        tool_call_id="first-sandbox-tool",
        store=None,
    )


@pytest.mark.anyio
@pytest.mark.parametrize("async_init", [False, True], ids=["sync", "async"])
async def test_lazy_aio_projects_before_first_tool_and_reuses_filtered_mounts(lazy_aio_env, async_init):
    env = lazy_aio_env
    thread_id = "thread-policy"
    shared_id = env.provider._sandbox_id_for_thread(thread_id, "alice")
    allowed = {"public-allowed", "custom-allowed", "integration-allowed"}
    middleware = SandboxMiddleware(lazy_init=True, available_skills=allowed)
    context = {"thread_id": thread_id, "user_id": "alice"}
    state = {"messages": [HumanMessage(content="Hello, how are you?")]}
    runtime = Runtime(context=context)

    if async_init:
        update = await middleware.abefore_agent(state, runtime)
    else:
        update = middleware.before_agent(state, runtime)

    projection = env.paths.thread_skills_view_dir(thread_id, user_id="alice")
    assert update is None
    assert "sandbox" not in state
    assert "sandbox_id" not in context
    assert env.backend.created == []
    assert env.backend.discovered == []
    assert (projection / "public/public-allowed/SKILL.md").is_file()
    assert (projection / "custom/custom-allowed/SKILL.md").is_file()
    assert (projection / "integrations/test-provider/integration-allowed/SKILL.md").is_file()
    assert not any(projection.rglob("*-denied"))

    tool_runtime = _tool_runtime(state, context)
    if async_init:
        sandbox = await ensure_sandbox_initialized_async(tool_runtime)
    else:
        sandbox = ensure_sandbox_initialized(tool_runtime)

    policy_id = env.provider._sandbox_id_for_thread(thread_id, "alice")
    assert sandbox.id == policy_id != shared_id
    assert env.backend.discovered == [policy_id]
    assert len(env.backend.created) == 1
    created_thread, created_id, kwargs = env.backend.created[0]
    assert (created_thread, created_id) == (thread_id, policy_id)
    skill_mounts = {destination: (Path(source), read_only) for source, destination, read_only in kwargs["extra_mounts"] if destination.startswith("/mnt/skills/")}
    assert skill_mounts == {f"/mnt/skills/{category}": (projection / category, True) for category in ("public", "custom", "legacy", "integrations")}
    assert kwargs["config_mount_exclusion_root"] == "/mnt/skills"
    assert state["sandbox"] == {"sandbox_id": policy_id}
    assert context["sandbox_id"] == policy_id

    # A later run can narrow the stable mounted view before claiming this
    # thread's warm sandbox. It must not fall back to shared-view discovery.
    if async_init:
        await middleware.aafter_agent(state, runtime)
    else:
        middleware.after_agent(state, runtime)
    assert policy_id in env.provider._warm_pool
    narrowed = SandboxMiddleware(lazy_init=True, available_skills={"public-allowed"})
    next_context = {"thread_id": thread_id, "user_id": "alice"}
    next_state = {"messages": [HumanMessage(content="Hello again")]}
    next_runtime = Runtime(context=next_context)
    if async_init:
        assert await narrowed.abefore_agent(next_state, next_runtime) is None
        reused = await ensure_sandbox_initialized_async(_tool_runtime(next_state, next_context))
    else:
        assert narrowed.before_agent(next_state, next_runtime) is None
        reused = ensure_sandbox_initialized(_tool_runtime(next_state, next_context))
    assert reused.id == policy_id
    assert len(env.backend.created) == 1
    assert env.backend.discovered == [policy_id]
    assert (skill_mounts["/mnt/skills/public"][0] / "public-allowed/SKILL.md").is_file()
    assert not (skill_mounts["/mnt/skills/custom"][0] / "custom-allowed").exists()
    assert not (skill_mounts["/mnt/skills/integrations"][0] / "test-provider/integration-allowed").exists()


@pytest.mark.anyio
async def test_lost_aio_instance_recreates_only_the_authorized_skill_view(lazy_aio_env, monkeypatch):
    env = lazy_aio_env
    monkeypatch.setattr(env.backend, "probe_instance", lambda info: "gone" if env.backend.is_absent(info.sandbox_id) else "ready")
    middleware = SandboxMiddleware(lazy_init=True, available_skills={"public-allowed"})
    state = {"messages": [HumanMessage(content="Read the projected skill")]}
    context = {"thread_id": "thread-policy", "user_id": "alice"}
    runtime = Runtime(context=context)
    await middleware.abefore_agent(state, runtime)
    tool_runtime = _tool_runtime(state, context)
    try:
        first = await ensure_sandbox_initialized_async(tool_runtime)
        env.backend.running.pop(first.id)
        env.provider.report_failure(SandboxInstanceRef(first.id, first), SandboxFailureEvidence.SUSPECT)
        current = await ensure_sandbox_initialized_async(tool_runtime)
        assert current is not first and current.id == first.id
        assert [sid for _, sid, _ in env.backend.created] == [first.id, first.id]
        original, replacement = [options for _, _, options in env.backend.created]
        assert replacement["extra_mounts"] == original["extra_mounts"]
        assert replacement["config_mount_exclusion_root"] == "/mnt/skills"
        projection = env.paths.thread_skills_view_dir("thread-policy", user_id="alice")
        assert (projection / "public/public-allowed/SKILL.md").is_file()
        assert not any(projection.rglob("*-denied"))
        assert state["sandbox"] == {"sandbox_id": current.id}
    finally:
        await middleware.aafter_agent(state, runtime)
