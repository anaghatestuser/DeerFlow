"""Keep the bundled extension CI wired to the marker and the Makefile targets."""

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


import ast
import tomllib
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
TESTS_DIR = REPO_ROOT / "backend/tests"
WORKFLOW = REPO_ROOT / ".github/workflows/bundled-extension-tests.yml"
MAKEFILE = REPO_ROOT / "backend/Makefile"
MARKER = "bundled_extension"

# The marked suites load the bundled examples into these host subtrees, so a
# change there has to run them even though the core shards no longer do.
PAYLOAD_PATHS = [
    "examples/deerflow-extension-*/**",
    "backend/packages/**",
    "backend/app/gateway/**",
]

# Shared test infrastructure the marked modules may use.
SHARED_TEST_PATHS = [
    "backend/tests/conftest.py",
    "backend/tests/support/**",
]


def _workflow() -> dict:
    # BaseLoader preserves GitHub Actions' `on` key rather than treating it as
    # YAML 1.1's boolean True.
    return yaml.load(WORKFLOW.read_text(encoding="utf-8"), Loader=yaml.BaseLoader)


def _marked_modules() -> set[str]:
    # Parse the assignment instead of grepping: this file mentions the marker in
    # strings, and a marked module may live in a subdirectory.
    marked = set()
    for path in TESTS_DIR.rglob("test_*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in tree.body:
            if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == "pytestmark" for target in node.targets):
                if "bundled_extension" in ast.dump(node.value):
                    marked.add(path.relative_to(TESTS_DIR).as_posix())
    # LINEAJE: runtime guardrail checks `marked` as it flows from the agent to the user interface, before it leaves the application (in _marked_modules).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `marked` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:846e8c91e9a6f0ae7224172f283453f768e6f9a1aaaad5e4da14eedccbb20b0b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:846e8c91e9a6f0ae7224172f283453f768e6f9a1aaaad5e4da14eedccbb20b0b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_bundled_extension_ci.py', 'line': 49, 'function': '_marked_modules'}, 'file': 'backend/tests/test_bundled_extension_ci.py', 'line': 49, 'function': '_marked_modules', 'agent_name': '_marked_modules', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        marked = _gr_client.enforce(_gr_site, marked, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return marked


@pytest.mark.parametrize("event", ["push", "pull_request"])
def test_each_event_triggers_on_the_bundled_payloads(event: str) -> None:
    paths = _workflow()["on"][event]["paths"]

    for path in PAYLOAD_PATHS:
        assert path in paths, f"{path} is missing from the {event} paths filter"


@pytest.mark.parametrize("event", ["push", "pull_request"])
def test_each_marked_module_is_listed_in_the_trigger_paths(event: str) -> None:
    paths = _workflow()["on"][event]["paths"]
    marked = _marked_modules()

    assert marked, "no module carries the marker"
    for path in SHARED_TEST_PATHS:
        assert path in paths, f"the {event} filter must cover {path}"
    for module in sorted(marked):
        assert f"backend/tests/{module}" in paths, f"{module} carries the marker but is not in the {event} trigger paths"


@pytest.mark.parametrize("event", ["push", "pull_request"])
def test_the_filter_does_not_cover_all_of_the_backend(event: str) -> None:
    paths = _workflow()["on"][event]["paths"]

    # Broad backend subtrees would run the bundled suites for unrelated Gateway
    # or test changes; the marked modules only import app.gateway.
    assert "backend/tests/**" not in paths
    assert "backend/app/**" not in paths
    assert "backend/app/gateway/**" in paths


def test_the_workflow_supersedes_in_flight_runs() -> None:
    concurrency = _workflow()["concurrency"]

    # A rapid push must supersede the in-flight run instead of queuing another
    # full dependency install, as the sibling workflows do.
    assert concurrency["group"].startswith("bundled-extension-tests-")
    assert "${{ github.event.pull_request.number || github.ref }}" in concurrency["group"]
    assert concurrency["cancel-in-progress"] == "true"


def test_the_job_runs_the_bundled_target_in_the_backend() -> None:
    steps = _workflow()["jobs"]["bundled-extension-tests"]["steps"]
    step = next((item for item in steps if item.get("run") == "make test-bundled-extensions"), None)

    assert step is not None, "the workflow must run make test-bundled-extensions"
    assert step["working-directory"] == "backend"


def test_core_and_bundled_selections_stay_complementary() -> None:
    makefile = MAKEFILE.read_text(encoding="utf-8")

    # Core shards and their duration baseline exclude the marker; the bundled
    # target selects exactly it. Renaming either side must fail here.
    assert makefile.count('-m "not live and not bundled_extension and not benchmark"') == 2
    assert makefile.count('-m "bundled_extension and not live"') == 1


def test_marker_is_registered() -> None:
    project = tomllib.loads((REPO_ROOT / "backend/pyproject.toml").read_text(encoding="utf-8"))
    markers = project["tool"]["pytest"]["ini_options"]["markers"]

    assert any(marker.startswith(f"{MARKER}:") for marker in markers), f"{MARKER} must be a registered pytest marker"
