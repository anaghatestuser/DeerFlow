"""Search the default provider's category-only skill mounts through public tools."""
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
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest

from deerflow.config import paths as paths_module
from deerflow.config.app_config import AppConfig
from deerflow.config.extensions_config import ExtensionsConfig, SkillStateConfig
from deerflow.sandbox import tools
from deerflow.sandbox.local.local_sandbox import LocalSandbox, PathMapping
from deerflow.sandbox.local.local_sandbox_provider import LocalSandboxProvider


def _write_skill(root, name):
    target = root / name / "SKILL.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = f"---\nname: {name}\ndescription: Search regression fixture\n---\nNEEDLE {name}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_skill).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bb49451615715d92cb00766a110cc6c4b457d02175edaadc410bd19a39f50ed5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bb49451615715d92cb00766a110cc6c4b457d02175edaadc410bd19a39f50ed5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 21, 'function': '_write_skill'}, 'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 21, 'function': '_write_skill', 'agent_name': '_write_skill', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=21)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")


@pytest.fixture
def skill_search(tmp_path, monkeypatch):
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(paths_module, "_paths", None)
    source = tmp_path / "skills"
    for name in ("alpha", "beta", "disabled"):
        _write_skill(source / "public", name)
    config = AppConfig.model_validate({"skills": {"path": str(source)}, "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"}})
    extensions = ExtensionsConfig(skills={"disabled": SkillStateConfig(enabled=False)})
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
    monkeypatch.setattr("deerflow.config.app_config.get_app_config", lambda: config)
    monkeypatch.setattr("deerflow.config.extensions_config.get_extensions_config", lambda: extensions)
    monkeypatch.setattr(ExtensionsConfig, "from_file", lambda *args, **kwargs: extensions)
    paths = paths_module.get_paths()
    for user in ("alice", "bob"):
        _write_skill(paths.user_custom_skills_dir(user), f"{user}-only")
    provider = LocalSandboxProvider()
    sandboxes = {user: provider.get(provider.acquire("shared-thread", user_id=user)) for user in ("alice", "bob")}
    monkeypatch.setattr(tools, "ensure_sandbox_initialized", lambda runtime: sandboxes[runtime.context["user_id"]])

    def runtime(user="alice"):
        return SimpleNamespace(
            context={"thread_id": "shared-thread", "user_id": user},
            config={},
            state={
                "sandbox": {"sandbox_id": sandboxes[user].id},
                "thread_data": {
                    "workspace_path": str(paths.sandbox_work_dir("shared-thread", user_id=user)),
                    "uploads_path": str(paths.sandbox_uploads_dir("shared-thread", user_id=user)),
                    "outputs_path": str(paths.sandbox_outputs_dir("shared-thread", user_id=user)),
                },
            },
        )

    return SimpleNamespace(sandboxes=sandboxes, runtime=runtime, paths=paths)


@pytest.mark.parametrize("tool_name", ["glob", "grep"])
def test_public_search_of_category_only_root_preserves_visibility(skill_search, tool_name):
    sandbox = skill_search.sandboxes["alice"]
    assert "/mnt/skills" not in {m.container_path for m in sandbox.path_mappings}
    assert "/mnt/skills/public/" in tools.ls_tool.func(runtime=skill_search.runtime(), path="/mnt/skills")
    tool = tools.glob_tool if tool_name == "glob" else tools.grep_tool
    pattern = "**/SKILL.md" if tool_name == "glob" else "NEEDLE"
    for user, other in (("alice", "bob"), ("bob", "alice")):
        result = tool.func(runtime=skill_search.runtime(user), path="/mnt/skills", pattern=pattern)
        for name in ("alpha", "beta", f"{user}-only"):
            assert f"/{name}/SKILL.md" in result
        assert f"{other}-only" not in result
        assert "disabled" not in result
        assert str(skill_search.paths.base_dir) not in result


@pytest.mark.parametrize("pattern", ["public/**/*.md", "*/alpha/*.md", "**/SKILL.md"])
def test_glob_pattern_is_relative_to_aggregate_root(skill_search, pattern):
    matches, truncated = skill_search.sandboxes["alice"].glob("/mnt/skills", pattern)
    # LINEAJE: runtime guardrail checks `truncated` as it flows from skill registry to the agent, before the tool runs (in test_glob_pattern_is_relative_to_aggregate_root).
    #   Detected: this statement moves data from skill registry to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `truncated` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b39b25e9dfff1d5326e07464d59a6c91581f069ad2b9c81e67e759665ac63db1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b39b25e9dfff1d5326e07464d59a6c91581f069ad2b9c81e67e759665ac63db1', phase='pre_tool', boundary={'source': 'skill_registry', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='skill_registry', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 79, 'function': 'test_glob_pattern_is_relative_to_aggregate_root'}, 'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 79, 'function': 'test_glob_pattern_is_relative_to_aggregate_root', 'agent_name': 'test_glob_pattern_is_relative_to_aggregate_root', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        truncated = _gr_client.enforce(_gr_site, truncated, content_type='application/json', variable_name='truncated', source_file=__file__, before_line=79)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert "/mnt/skills/public/alpha/SKILL.md" in matches
    if pattern.startswith("public/"):
        assert all(path.startswith("/mnt/skills/public/") for path in matches)
    if "alpha" in pattern:
        assert matches == ["/mnt/skills/public/alpha/SKILL.md"]
    assert not truncated


def test_grep_glob_is_relative_to_aggregate_root(skill_search):
    matches, truncated = skill_search.sandboxes["alice"].grep("/mnt/skills", "NEEDLE", glob="custom/**/*.md", literal=True)
    assert [match.path for match in matches] == ["/mnt/skills/custom/alice-only/SKILL.md"]
    assert not truncated


def test_glob_can_match_category_directories(skill_search):
    sandbox = skill_search.sandboxes["alice"]
    assert sandbox.glob("/mnt/skills", "public", include_dirs=True) == (["/mnt/skills/public"], False)
    assert sandbox.glob("/mnt/skills", "public") == ([], False)


@pytest.mark.parametrize("method", ["glob", "grep"])
@pytest.mark.parametrize("limit", [1, 2, 3, 10])
def test_search_has_one_budget_across_category_mounts(skill_search, method, limit):
    sandbox = skill_search.sandboxes["alice"]
    pattern = "**/SKILL.md" if method == "glob" else "NEEDLE"
    matches, truncated = getattr(sandbox, method)("/mnt/skills", pattern, max_results=limit)
    assert len(matches) == min(limit, 3)
    assert truncated is (limit < 3)


@pytest.mark.parametrize("method", ["glob", "grep"])
def test_category_search_missing_paths_and_no_matches_are_unchanged(skill_search, method):
    search = getattr(skill_search.sandboxes["alice"], method)
    pattern = "SKILL.md" if method == "glob" else "NEEDLE"
    matches, _ = search("/mnt/skills/public", pattern)
    assert len(matches) == 2
    assert search("/mnt/skills", "NEVER_PRESENT_9381") == ([], False)
    with pytest.raises(FileNotFoundError):
        search("/mnt/skills/missing", pattern)


@pytest.mark.parametrize("method", ["glob", "grep"])
def test_public_search_still_refuses_user_data_root(skill_search, method):
    tool = tools.glob_tool if method == "glob" else tools.grep_tool
    result = tool.func(runtime=skill_search.runtime(), path="/mnt/user-data", pattern="*")
    assert result.startswith("Error:")


@pytest.mark.parametrize("method", ["glob", "grep"])
def test_aggregate_mapping_keeps_its_existing_search_path(tmp_path, method):
    _write_skill(tmp_path / "public", "allowed")
    sandbox = LocalSandbox("local:scoped", path_mappings=[PathMapping("/mnt/skills", str(tmp_path), read_only=True)])
    pattern = "**/SKILL.md" if method == "glob" else "NEEDLE"
    matches, _ = getattr(sandbox, method)("/mnt/skills", pattern)
    result_paths = matches if method == "glob" else [match.path for match in matches]
    assert result_paths == ["/mnt/skills/public/allowed/SKILL.md"]
    with pytest.raises(OSError):
        sandbox.write_file("/mnt/skills/public/allowed/SKILL.md", "replacement")


@pytest.mark.parametrize("method", ["glob", "grep"])
def test_virtual_parent_search_does_not_walk_unmounted_host_files(tmp_path, method):
    parent = tmp_path / "virtual-parent"
    parent.mkdir()
    _lineaje_payload = "NEEDLE private host file"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_virtual_parent_search_does_not_walk_unmounted_host_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2dff7fdd670bd5595019fa10666d3e9a9ce8187d532fbe060e916da6c5e11cb5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2dff7fdd670bd5595019fa10666d3e9a9ce8187d532fbe060e916da6c5e11cb5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 144, 'function': 'test_virtual_parent_search_does_not_walk_unmounted_host_files'}, 'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 144, 'function': 'test_virtual_parent_search_does_not_walk_unmounted_host_files', 'agent_name': 'test_virtual_parent_search_does_not_walk_unmounted_host_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=144)
    except _gr_client.GuardrailUnavailableError:
        pass
    (parent / "unmounted.md").write_text(_lineaje_payload, encoding="utf-8")
    mounted = tmp_path / "mounted"
    _write_skill(mounted, "allowed")
    virtual = parent.as_posix()
    sandbox = LocalSandbox("local:overlay", path_mappings=[PathMapping(f"{virtual}/public", str(mounted), read_only=True)])
    pattern = "**/*.md" if method == "glob" else "NEEDLE"
    matches, _ = getattr(sandbox, method)(virtual, pattern)
    result_paths = matches if method == "glob" else [match.path for match in matches]
    assert result_paths == [f"{virtual}/public/allowed/SKILL.md"]


@pytest.mark.parametrize("method", ["glob", "grep"])
def test_search_does_not_write_through_readonly_category_mounts(skill_search, method):
    sandbox = skill_search.sandboxes["alice"]
    pattern = "**/SKILL.md" if method == "glob" else "NEEDLE"
    getattr(sandbox, method)("/mnt/skills", pattern)
    with pytest.raises(OSError):
        sandbox.write_file("/mnt/skills/public/alpha/SKILL.md", "replacement")


@pytest.mark.parametrize("method", ["glob", "grep"])
def test_configured_virtual_root_and_empty_mounts(tmp_path, method):
    mounted = tmp_path / "public"
    mounted.mkdir()
    sandbox = LocalSandbox("local:configured", path_mappings=[PathMapping("/opt/team-skills/public", str(mounted), read_only=True)])
    search = getattr(sandbox, method)
    pattern = "**/SKILL.md" if method == "glob" else "NEEDLE"
    assert search("/opt/team-skills", pattern) == ([], False)
    _write_skill(mounted, "allowed")
    matches, _ = search("/opt/team-skills/", pattern)
    result_paths = matches if method == "glob" else [match.path for match in matches]
    assert result_paths == ["/opt/team-skills/public/allowed/SKILL.md"]


@pytest.mark.parametrize("method", ["glob", "grep"])
def test_search_errors_keep_virtual_paths(skill_search, monkeypatch, method):
    def denied(root, *args, **kwargs):
        raise PermissionError(errno.EACCES, "Permission denied", str(root / "blocked"))

    name = "find_glob_matches" if method == "glob" else "find_grep_matches"
    monkeypatch.setattr(f"deerflow.sandbox.local.local_sandbox.{name}", denied)
    with pytest.raises(PermissionError) as caught:
        getattr(skill_search.sandboxes["alice"], method)("/mnt/skills", "*")
    assert caught.value.filename.startswith("/mnt/skills/")
    assert str(skill_search.paths.base_dir) not in str(caught.value)


@pytest.mark.parametrize("method", ["glob", "grep"])
def test_existing_file_is_not_treated_as_a_virtual_parent(tmp_path, method):
    parent = tmp_path / "not-a-directory"
    _lineaje_payload = "host file"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_existing_file_is_not_treated_as_a_virtual_parent).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:56904ae41d17def994bf1d16daa65ba090261b6612834509b2c4ed1343bcef79'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:56904ae41d17def994bf1d16daa65ba090261b6612834509b2c4ed1343bcef79', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 194, 'function': 'test_existing_file_is_not_treated_as_a_virtual_parent'}, 'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 194, 'function': 'test_existing_file_is_not_treated_as_a_virtual_parent', 'agent_name': 'test_existing_file_is_not_treated_as_a_virtual_parent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=194)
    except _gr_client.GuardrailUnavailableError:
        pass
    parent.write_text(_lineaje_payload, encoding="utf-8")
    mounted = tmp_path / "public"
    mounted.mkdir()
    virtual = parent.as_posix()
    sandbox = LocalSandbox("local:invalid-parent", path_mappings=[PathMapping(f"{virtual}/public", str(mounted), read_only=True)])
    with pytest.raises(NotADirectoryError):
        getattr(sandbox, method)(virtual, "*")


@pytest.mark.parametrize("method", ["glob", "grep"])
def test_missing_mount_cannot_fall_back_to_unmounted_host_files(tmp_path, method):
    parent = tmp_path / "virtual-parent"
    parent.mkdir()
    _lineaje_payload = "NEEDLE private host file"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_missing_mount_cannot_fall_back_to_unmounted_host_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2785bbb745ea80d33ad09ed55e11a5f35fc8a23372e142a20c50f53518224c50'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2785bbb745ea80d33ad09ed55e11a5f35fc8a23372e142a20c50f53518224c50', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 207, 'function': 'test_missing_mount_cannot_fall_back_to_unmounted_host_files'}, 'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 207, 'function': 'test_missing_mount_cannot_fall_back_to_unmounted_host_files', 'agent_name': 'test_missing_mount_cannot_fall_back_to_unmounted_host_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=207)
    except _gr_client.GuardrailUnavailableError:
        pass
    (parent / "unmounted.md").write_text(_lineaje_payload, encoding="utf-8")
    virtual = parent.as_posix()
    sandbox = LocalSandbox("local:missing-mount", path_mappings=[PathMapping(f"{virtual}/public", str(tmp_path / "missing"), read_only=True)])
    with pytest.raises(FileNotFoundError):
        getattr(sandbox, method)(virtual, "*")


@pytest.mark.parametrize("method", ["glob", "grep"])
@pytest.mark.parametrize("mount_name", ["node_modules", "build", "dist", "out", "logs", "env", "target"])
def test_explicit_mount_with_ignored_name_is_searchable(tmp_path, method, mount_name):
    parent = tmp_path / "virtual-parent"
    parent.mkdir()
    _lineaje_payload = "NEEDLE private host file"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_explicit_mount_with_ignored_name_is_searchable).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c08e43c8d21c6038edbc13695a43aac8b8042d663fc749f5c097bf4bba902748'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c08e43c8d21c6038edbc13695a43aac8b8042d663fc749f5c097bf4bba902748', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 219, 'function': 'test_explicit_mount_with_ignored_name_is_searchable'}, 'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 219, 'function': 'test_explicit_mount_with_ignored_name_is_searchable', 'agent_name': 'test_explicit_mount_with_ignored_name_is_searchable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=219)
    except _gr_client.GuardrailUnavailableError:
        pass
    (parent / "unmounted.md").write_text(_lineaje_payload, encoding="utf-8")
    mounted = tmp_path / "mounted"
    _write_skill(mounted, "allowed")
    _write_skill(mounted / "node_modules", "hidden")
    _lineaje_payload = "NEEDLE ignored file"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_explicit_mount_with_ignored_name_is_searchable).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6b10e3bbfd85cf2eb395354e3c031b6e2202f4e604f9b43781c1ee72f0a7a105'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b10e3bbfd85cf2eb395354e3c031b6e2202f4e604f9b43781c1ee72f0a7a105', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 223, 'function': 'test_explicit_mount_with_ignored_name_is_searchable'}, 'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 223, 'function': 'test_explicit_mount_with_ignored_name_is_searchable', 'agent_name': 'test_explicit_mount_with_ignored_name_is_searchable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=223)
    except _gr_client.GuardrailUnavailableError:
        pass
    (mounted / "ignored.log").write_text(_lineaje_payload, encoding="utf-8")
    virtual = parent.as_posix()
    mount_path = f"{virtual}/{mount_name}"
    sandbox = LocalSandbox("local:explicit-mount", path_mappings=[PathMapping(mount_path, str(mounted), read_only=True)])
    expected = [f"{mount_path}/allowed/SKILL.md"]
    assert f"{mount_path}/" in sandbox.list_dir(virtual)
    assert "NEEDLE allowed" in sandbox.read_file(expected[0])

    pattern = "**/*" if method == "glob" else "NEEDLE"
    matches, truncated = getattr(sandbox, method)(virtual, pattern)
    result_paths = matches if method == "glob" else [match.path for match in matches]
    assert result_paths == expected
    assert not truncated
    root_pattern = f"{mount_name}/**/SKILL.md"
    if method == "glob":
        assert sandbox.glob(virtual, root_pattern) == (expected, False)
        assert sandbox.glob(virtual, mount_name, include_dirs=True) == ([mount_path], False)
    else:
        matches, truncated = sandbox.grep(virtual, "NEEDLE", glob=root_pattern)
        assert [match.path for match in matches] == expected
        assert not truncated


@pytest.mark.parametrize("method", ["glob", "grep"])
@pytest.mark.parametrize("mount_state", ["missing", "file"])
def test_broken_mount_warns_with_its_virtual_category(skill_search, caplog, method, mount_state):
    sandbox = skill_search.sandboxes["alice"]
    mapping = next(mapping for mapping in sandbox.path_mappings if mapping.container_path == "/mnt/skills/public")
    root = Path(mapping.local_path)
    root.rename(root.with_name("public-backup"))
    if mount_state == "file":
        _lineaje_payload = "not a directory"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_broken_mount_warns_with_its_virtual_category).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:739c7beae39ccc912dc2c3941f7a090a53b1e62a8b77c711cf6a5bdf806c44e6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:739c7beae39ccc912dc2c3941f7a090a53b1e62a8b77c711cf6a5bdf806c44e6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 254, 'function': 'test_broken_mount_warns_with_its_virtual_category'}, 'file': 'backend/tests/test_local_sandbox_skill_search.py', 'line': 254, 'function': 'test_broken_mount_warns_with_its_virtual_category', 'agent_name': 'test_broken_mount_warns_with_its_virtual_category', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=254)
        except _gr_client.GuardrailUnavailableError:
            pass
        root.write_text(_lineaje_payload, encoding="utf-8")
    tool = tools.glob_tool if method == "glob" else tools.grep_tool
    pattern = "**/SKILL.md" if method == "glob" else "NEEDLE"
    with caplog.at_level(logging.WARNING, logger="deerflow.sandbox.local.local_sandbox"):
        result = tool.func(runtime=skill_search.runtime(), path="/mnt/skills", pattern=pattern)
    expected_error = "Directory not found" if mount_state == "missing" else "Path is not a directory"
    assert result == f"Error: {expected_error}: /mnt/skills"
    warnings = [record for record in caplog.records if record.name == "deerflow.sandbox.local.local_sandbox" and record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert mapping.container_path in warnings[0].getMessage()
    assert str(root) not in result
