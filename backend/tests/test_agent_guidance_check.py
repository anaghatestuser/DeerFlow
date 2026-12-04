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


import importlib.util
from pathlib import Path, PurePosixPath

REPO_ROOT = Path(__file__).resolve().parents[2]
CHECKER_PATH = REPO_ROOT / "scripts" / "check_agent_guidance.py"
EXPECTED_GUIDANCE_PATHS = {
    "AGENTS.md",
    "docker/AGENTS.md",
    "skills/AGENTS.md",
    "skills/public/data-analysis/AGENTS.md",
    "skills/public/video-generation/AGENTS.md",
    "backend/AGENTS.md",
    "backend/tests/AGENTS.md",
    "backend/scripts/benchmark/AGENTS.md",
    "frontend/AGENTS.md",
    "backend/app/gateway/AGENTS.md",
    "backend/app/gateway/routers/AGENTS.md",
    "backend/app/channels/AGENTS.md",
    "backend/packages/harness/deerflow/AGENTS.md",
    "backend/packages/harness/deerflow/agents/AGENTS.md",
    "backend/packages/harness/deerflow/agents/middlewares/AGENTS.md",
    "backend/packages/harness/deerflow/agents/memory/AGENTS.md",
    "backend/packages/harness/deerflow/agents/task_continuity/AGENTS.md",
    "backend/packages/harness/deerflow/community/AGENTS.md",
    "backend/packages/harness/deerflow/community/groundroute/AGENTS.md",
    "backend/packages/harness/deerflow/community/jina_ai/AGENTS.md",
    "backend/packages/harness/deerflow/community/ragflow/AGENTS.md",
    "backend/packages/harness/deerflow/community/serper/AGENTS.md",
    "backend/packages/harness/deerflow/community/tavily/AGENTS.md",
    "backend/packages/harness/deerflow/community/ddg_search/AGENTS.md",
    "backend/packages/harness/deerflow/community/e2b_sandbox/AGENTS.md",
    "backend/packages/harness/deerflow/community/aio_sandbox/AGENTS.md",
    "backend/packages/harness/deerflow/community/boxlite/AGENTS.md",
    "backend/packages/harness/deerflow/community/browser_automation/AGENTS.md",
    "backend/packages/harness/deerflow/community/opensandbox/AGENTS.md",
    "backend/packages/harness/deerflow/community/boxd_sandbox/AGENTS.md",
    "backend/packages/harness/deerflow/community/vefaas_sandbox/AGENTS.md",
    "backend/packages/harness/deerflow/config/AGENTS.md",
    "backend/packages/harness/deerflow/extensions/AGENTS.md",
    "backend/packages/harness/deerflow/runtime/AGENTS.md",
    "backend/packages/harness/deerflow/sandbox/AGENTS.md",
    "backend/packages/harness/deerflow/mcp/AGENTS.md",
    "backend/packages/harness/deerflow/models/AGENTS.md",
    "backend/packages/harness/deerflow/persistence/AGENTS.md",
    "backend/packages/harness/deerflow/persistence/migrations/AGENTS.md",
    "backend/packages/harness/deerflow/persistence/user/AGENTS.md",
    "backend/packages/harness/deerflow/skills/AGENTS.md",
    "backend/packages/harness/deerflow/storage/AGENTS.md",
    "backend/packages/harness/deerflow/subagents/AGENTS.md",
    "backend/packages/harness/deerflow/tools/AGENTS.md",
    "backend/packages/harness/deerflow/tracing/AGENTS.md",
    "backend/packages/harness/deerflow/tui/AGENTS.md",
    "backend/packages/harness/deerflow/typesafe/AGENTS.md",
    "backend/packages/harness/deerflow/uploads/AGENTS.md",
    "backend/packages/harness/deerflow/utils/AGENTS.md",
    "frontend/src/AGENTS.md",
    "frontend/src/components/workspace/AGENTS.md",
    "frontend/src/components/workspace/browser-view/AGENTS.md",
    "frontend/src/core/auth/AGENTS.md",
    "frontend/src/core/background-tasks/AGENTS.md",
    "frontend/src/core/memory/AGENTS.md",
    "frontend/src/core/models/AGENTS.md",
    "frontend/tests/e2e/AGENTS.md",
    "scripts/AGENTS.md",
    "examples/deerflow-extension-agent-teams/AGENTS.md",
    "examples/deerflow-extension-workflows/AGENTS.md",
    "examples/deerflow-extension-weknora/AGENTS.md",
    "examples/deerflow-extension-knowledge-management/AGENTS.md",
    "examples/deerflow-extension-knowledge-platform/AGENTS.md",
    "examples/deerflow-extension-knowledge-center/AGENTS.md",
    "examples/deerflow-extension-lightrag/AGENTS.md",
}


def _load_checker():
    assert CHECKER_PATH.exists(), f"{CHECKER_PATH} must exist"
    spec = importlib.util.spec_from_file_location("deerflow_agent_guidance_check", CHECKER_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    # LINEAJE: runtime guardrail checks `module` as it flows from the agent to the user interface, before it leaves the application (in _load_checker).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `module` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e411028e9b68af5a127c9206438b31f9a5c5300e6f659b1dbc2dcfa34fdd09fa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e411028e9b68af5a127c9206438b31f9a5c5300e6f659b1dbc2dcfa34fdd09fa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_agent_guidance_check.py', 'line': 84, 'function': '_load_checker'}, 'file': 'backend/tests/test_agent_guidance_check.py', 'line': 84, 'function': '_load_checker', 'agent_name': '_load_checker', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        module = _gr_client.enforce(_gr_site, module, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return module


checker = _load_checker()


def _files(**overrides: str) -> dict[PurePosixPath, str]:
    files = {PurePosixPath("AGENTS.md"): "# Repository instructions\n"}
    files.update({PurePosixPath(path): text for path, text in overrides.items()})
    # LINEAJE: runtime guardrail checks `files` as it flows from the agent to the user interface, before it leaves the application (in _files).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `files` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a7adbf58f024fd81ee5622964f92b6022b3e56ca2bc438b3992fba3025fb9b62'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a7adbf58f024fd81ee5622964f92b6022b3e56ca2bc438b3992fba3025fb9b62', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_agent_guidance_check.py', 'line': 93, 'function': '_files'}, 'file': 'backend/tests/test_agent_guidance_check.py', 'line': 93, 'function': '_files', 'agent_name': '_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        files = _gr_client.enforce(_gr_site, files, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return files


def _codes(findings, severity: str | None = None) -> list[str]:
    return [finding.code for finding in findings if severity is None or finding.severity == severity]


def test_normalized_utf8_size_uses_lf_and_counts_non_ascii_bytes() -> None:
    assert checker.normalized_utf8_size("a\r\n中\r") == len("a\n中\n".encode())


def test_single_file_over_hard_limit_is_an_error(tmp_path: Path) -> None:
    files = _files(**{"backend/AGENTS.md": "x" * (checker.AGENT_HARD + 1)})

    assert _codes(checker.analyze(tmp_path, files), "error") == ["AG001"]


def test_single_file_between_soft_and_hard_limit_is_a_warning(tmp_path: Path) -> None:
    files = _files(**{"backend/AGENTS.md": "x" * (checker.AGENT_SOFT + 1)})

    findings = checker.analyze(tmp_path, files)

    assert _codes(findings, "warning") == ["AG001"]
    assert _codes(findings, "error") == []


def test_file_at_soft_limit_has_no_finding(tmp_path: Path) -> None:
    files = _files(**{"backend/AGENTS.md": "x" * checker.AGENT_SOFT})

    assert checker.analyze(tmp_path, files) == []


def test_effective_ancestor_chain_can_fail_when_each_file_is_valid(tmp_path: Path) -> None:
    size = checker.AGENT_HARD - 1
    files = _files(
        **{
            "AGENTS.md": "r" * size,
            "backend/AGENTS.md": "m" * size,
            "backend/app/AGENTS.md": "l" * size,
            "backend/app/gateway/AGENTS.md": "g" * size,
            "backend/app/gateway/routers/AGENTS.md": "o" * size,
        }
    )

    findings = checker.analyze(tmp_path, files)

    assert "AG001" not in _codes(findings, "error")
    assert [finding.path.as_posix() for finding in findings if finding.code == "AG002" and finding.severity == "error"] == ["backend/app/gateway/routers/AGENTS.md"]


def test_legacy_hard_violation_may_shrink_but_may_not_grow(tmp_path: Path) -> None:
    base = _files(**{"AGENTS.md": "x" * (checker.AGENT_HARD + 2)})
    smaller = _files(**{"AGENTS.md": "x" * (checker.AGENT_HARD + 1)})
    grown = _files(**{"AGENTS.md": "x" * (checker.AGENT_HARD + 3)})

    smaller_findings = checker.analyze(tmp_path, smaller, base_files=base)
    grown_findings = checker.analyze(tmp_path, grown, base_files=base)

    assert "AG001" not in _codes(smaller_findings, "error")
    assert "AG001" in _codes(grown_findings, "error")


def test_root_readme_over_hard_limit_is_an_error(tmp_path: Path) -> None:
    findings = checker.analyze(tmp_path, _files(**{"README.md": "x" * (16 * 1024 + 1)}))

    assert _codes(findings, "error") == ["AG003"]


def test_only_the_root_readme_is_budgeted(tmp_path: Path) -> None:
    files = _files(**{"README.md": "x" * (12 * 1024), "backend/README.md": "x" * (64 * 1024)})

    assert checker.analyze(tmp_path, files) == []
    assert checker.budgeted_paths(files) == {PurePosixPath("AGENTS.md"), PurePosixPath("README.md")}


def test_oversized_readme_may_shrink_but_may_not_grow(tmp_path: Path) -> None:
    base = _files(**{"README.md": "x" * (64 * 1024)})
    smaller = _files(**{"README.md": "x" * (64 * 1024 - 1)})
    grown = _files(**{"README.md": "x" * (64 * 1024 + 1)})

    assert "AG003" not in _codes(checker.analyze(tmp_path, smaller, base_files=base), "error")
    assert "AG003" in _codes(checker.analyze(tmp_path, grown, base_files=base), "error")


def test_repository_readme_fits_hard_budget() -> None:
    files = {checker.README_PATH: (REPO_ROOT / "README.md").read_text(encoding="utf-8")}

    assert not [finding for finding in checker.analyze(REPO_ROOT, files) if finding.severity == "error"]


def test_discovery_uses_exact_agents_basename() -> None:
    paths = [
        PurePosixPath("AGENTS.md"),
        PurePosixPath("backend/AGENTS.md"),
        PurePosixPath("backend/CLAUDE.md"),
        PurePosixPath("backend/docs/GITHUB_AGENTS.md"),
    ]

    assert checker.guidance_paths(paths) == {
        PurePosixPath("AGENTS.md"),
        PurePosixPath("backend/AGENTS.md"),
    }


def test_repository_has_the_approved_scoped_guidance_shape() -> None:
    actual = {path.as_posix() for path in checker.guidance_paths(checker._worktree_paths(REPO_ROOT))}

    assert actual == EXPECTED_GUIDANCE_PATHS


def test_repository_exposes_one_local_and_one_ci_entrypoint() -> None:
    makefile = (REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    workflow = (REPO_ROOT / ".github" / "workflows" / "lint-check.yml").read_text(encoding="utf-8")

    assert "check-agent-guidance:" in makefile
    assert "scripts/check_agent_guidance.py" in makefile
    assert workflow.count("agent-guidance:") == 1
    assert "fetch-depth: 0" in workflow
    assert "--base-ref" in workflow
    assert "--before" in workflow


def test_repository_guidance_has_no_budget_finding() -> None:
    files = {PurePosixPath(relative): (REPO_ROOT / relative).read_text(encoding="utf-8") for relative in EXPECTED_GUIDANCE_PATHS}

    assert checker.analyze(REPO_ROOT, files) == []
