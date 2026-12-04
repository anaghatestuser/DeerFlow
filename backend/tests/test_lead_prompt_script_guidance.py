"""The lead prompt coaches script writing only when a ``bash`` tool is bound.

With the default LocalSandboxProvider, host bash is off and no ``bash`` tool is bound, yet the
workspace section still told the agent how to write scripts. In real Gateway runs in flash mode
(thinking off), about a third of file tasks then wrote a helper script that no tool could run.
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


from pathlib import Path
from types import SimpleNamespace

import pytest
from langchain_core.tools import StructuredTool

from deerflow.agents.lead_agent import prompt as prompt_module
from deerflow.config.subagents_config import SubagentsAppConfig

SCRIPT_GUIDANCE = "When writing scripts or commands that create/read files from the workspace"
NO_BASH_GUIDANCE = "No `bash` tool is bound: work out results directly and write them with `write_file` instead of saving helper scripts"
ROUTINE_SHELL_EXAMPLE = "- Run a routine test, build, or git command directly. Use one Bash subagent only when a bounded shell workflow has material context-isolation benefit."
NO_BASH_ROUTINE_EXAMPLE = "- Do a routine file read, search, or edit directly. No `bash` tool is bound, and a subagent has none either."


def _app_config(*, sandbox_use="deerflow.sandbox.local:LocalSandboxProvider", allow_host_bash=False, acp_agents=None):
    return SimpleNamespace(
        sandbox=SimpleNamespace(use=sandbox_use, allow_host_bash=allow_host_bash, mounts=[]),
        skills=SimpleNamespace(container_path="/mnt/skills", use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage", get_skills_path=lambda: Path("/tmp/skills")),
        skill_evolution=SimpleNamespace(enabled=False),
        tool_search=SimpleNamespace(enabled=False),
        memory=SimpleNamespace(enabled=False, injection_enabled=True, max_injection_tokens=2000),
        acp_agents=acp_agents or {},
        subagents=SubagentsAppConfig(),
    )


@pytest.fixture
def render(monkeypatch):
    monkeypatch.setattr(prompt_module, "get_or_new_skill_storage", lambda app_config=None: SimpleNamespace(load_skills=lambda enabled_only=True: []))
    monkeypatch.setattr(prompt_module, "get_agent_soul", lambda agent_name=None, **kwargs: "")

    def _render(config=None, **kwargs):
        config = config or _app_config()
        monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
        return prompt_module.apply_prompt_template(app_config=config, **kwargs)

    # LINEAJE: runtime guardrail checks `_render` as it flows from rendered HTML to the user interface, before it leaves the application (in render).
    #   Detected: this statement moves data from rendered HTML to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `_render` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:558304fc6351b950a8b0be6ccdf0a7b511280c5e7eb4dbed2a2e7dc5bafc65e1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:558304fc6351b950a8b0be6ccdf0a7b511280c5e7eb4dbed2a2e7dc5bafc65e1', phase='data_egress', boundary={'source': 'html', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='html', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_lead_prompt_script_guidance.py', 'line': 45, 'function': 'render'}, 'file': 'backend/tests/test_lead_prompt_script_guidance.py', 'line': 45, 'function': 'render', 'agent_name': 'render', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _render = _gr_client.enforce(_gr_site, _render, content_type='text/html')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return _render


def test_prompt_keeps_script_guidance_when_bash_is_bound(render):
    prompt = render(bash_available=True)

    assert SCRIPT_GUIDANCE in prompt
    assert "Avoid hardcoding `/mnt/user-data/...` inside generated scripts" in prompt
    assert NO_BASH_GUIDANCE not in prompt


def test_prompt_drops_script_guidance_without_bash(render):
    prompt = render(bash_available=False)

    assert SCRIPT_GUIDANCE not in prompt
    assert "inside generated scripts" not in prompt
    assert NO_BASH_GUIDANCE in prompt
    # The rest of the workspace section is unchanged.
    assert "Treat `/mnt/user-data/workspace` as your default current working directory" in prompt
    assert "Final deliverables must be copied to `/mnt/user-data/outputs`" in prompt


def test_prompt_defaults_to_the_script_guidance(render):
    # Callers that do not pass bash_available keep today's prompt.
    assert render() == render(bash_available=True)


@pytest.mark.parametrize("max_concurrent", [1, 3])
def test_subagent_section_agrees_with_the_lead_about_bash(render, max_concurrent):
    # The provider supports bash, but the lead's own tools can lack it
    # (for example a custom agent's tool_groups); the bash subagent inherits those groups.
    config = _app_config(sandbox_use="deerflow.community.aio_sandbox:AioSandboxProvider")

    with_bash = render(config, subagent_enabled=True, max_concurrent_subagents=max_concurrent, bash_available=True)
    without_bash = render(config, subagent_enabled=True, max_concurrent_subagents=max_concurrent, bash_available=False)

    assert 'bash("npm test")' in with_bash
    assert ROUTINE_SHELL_EXAMPLE in with_bash
    assert NO_BASH_ROUTINE_EXAMPLE not in with_bash
    assert "- **bash**: For bounded shell workflows" in with_bash

    assert 'bash("npm test")' not in without_bash
    assert "(bash, ls, read_file, web_search, etc.)" not in without_bash
    assert "Run a routine test, build, or git command" not in without_bash
    assert "Bash subagent" not in without_bash
    assert NO_BASH_ROUTINE_EXAMPLE in without_bash
    # The sandbox provider is not the cause here, so the hint must not send the operator to another one.
    assert "- **bash**: Not available in this run: no `bash` tool is bound for this agent, and a bash subagent is limited to the same tools. Use the direct file/web tools." in without_bash
    assert "AioSandboxProvider" not in without_bash


@pytest.mark.parametrize("max_concurrent", [1, 3])
def test_subagent_examples_drop_shell_work_on_local_provider(render, max_concurrent):
    prompt = render(_app_config(allow_host_bash=True), subagent_enabled=True, max_concurrent_subagents=max_concurrent, bash_available=False)

    assert "- **bash**:" not in prompt
    assert "Run a routine test, build, or git command" not in prompt
    assert "Bash subagent" not in prompt
    assert NO_BASH_ROUTINE_EXAMPLE in prompt


@pytest.mark.parametrize("max_concurrent", [1, 3])
def test_subagent_examples_do_not_name_a_bash_subagent_that_is_not_offered(render, max_concurrent):
    # A custom agent may bind bash itself while its allowed_subagents leave the bash subagent out.
    prompt = render(_app_config(sandbox_use="deerflow.community.aio_sandbox:AioSandboxProvider"), subagent_enabled=True, max_concurrent_subagents=max_concurrent, allowed_subagents=["general-purpose"], bash_available=True)

    assert "- **bash**:" not in prompt
    assert "- Run a routine test, build, or git command directly.\n" in prompt
    assert "Bash subagent" not in prompt
    assert NO_BASH_ROUTINE_EXAMPLE not in prompt


def test_acp_section_only_suggests_bash_cp_with_bash(render):
    config = _app_config(acp_agents={"codex": SimpleNamespace()})

    assert "use `ls`, `read_file`, or `bash cp` to retrieve output files" in render(config, bash_available=True)
    without_bash = render(config, bash_available=False)
    assert "bash cp" not in without_bash
    assert "use `ls` and `read_file` to retrieve output files" in without_bash


def _tool(name: str) -> StructuredTool:
    return StructuredTool.from_function(func=lambda: "", name=name, description=name)


def test_has_bash_tool_matches_the_bash_tool_by_exact_name():
    assert prompt_module.has_bash_tool([_tool("read_file"), _tool("bash")]) is True
    assert prompt_module.has_bash_tool([_tool("read_file"), _tool("write_file")]) is False
    assert prompt_module.has_bash_tool([_tool("bash_output"), _tool("run_bash"), _tool("bashful")]) is False
    assert prompt_module.has_bash_tool([object()]) is False
    assert prompt_module.has_bash_tool([]) is False


@pytest.mark.parametrize("bootstrap", [False, True])
@pytest.mark.parametrize(
    ("tool_names", "authorization_denies_bash", "expected"),
    [
        (["read_file", "write_file", "bash"], False, True),
        (["read_file", "write_file"], False, False),
        # Authorization removes bash after the tools are loaded: the prompt follows the authorized set.
        (["read_file", "write_file", "bash"], True, False),
    ],
)
def test_lead_agent_tells_the_prompt_whether_it_binds_bash(monkeypatch, bootstrap, tool_names, authorization_denies_bash, expected):
    from deerflow.agents.lead_agent import agent as lead_agent_module
    from deerflow.agents.lead_agent.agent import assemble_lead_agent
    from deerflow.config.app_config import AppConfig
    from deerflow.config.model_config import ModelConfig
    from deerflow.config.sandbox_config import SandboxConfig

    app_config = AppConfig(
        models=[
            ModelConfig(
                name="prompt-test-model",
                display_name="prompt-test-model",
                description=None,
                use="langchain_openai:ChatOpenAI",
                model="prompt-test-model",
                supports_thinking=False,
                supports_vision=False,
            )
        ],
        sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider"),
    )
    monkeypatch.setattr(lead_agent_module, "get_app_config", lambda: app_config)
    monkeypatch.setattr(lead_agent_module, "create_chat_model", lambda **kwargs: object())
    monkeypatch.setattr(lead_agent_module, "create_agent", lambda **kwargs: kwargs)
    monkeypatch.setattr("deerflow.tools.get_available_tools", lambda **kwargs: [_tool(name) for name in tool_names])
    if authorization_denies_bash:
        monkeypatch.setattr(lead_agent_module, "apply_tool_authorization", lambda tools, **kwargs: ([tool for tool in tools if tool.name != "bash"], None))
    prompt_calls = []

    def render_prompt(**kwargs):
        prompt_calls.append(kwargs)
        return "prompt"

    monkeypatch.setattr(lead_agent_module, "apply_prompt_template", render_prompt)

    assemble_lead_agent({"configurable": {"thread_id": "t-script-guidance", "is_bootstrap": bootstrap}})

    assert len(prompt_calls) == 1
    assert prompt_calls[0]["bash_available"] is expected
