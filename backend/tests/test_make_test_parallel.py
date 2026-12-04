"""Exercise the backend test scheduler with offline worker doubles."""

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
import subprocess
import sys
from pathlib import Path

import pytest

BACKEND_ROOT = Path(__file__).resolve().parents[1]
MAKE = shutil.which("make")
pytestmark = pytest.mark.skipif(MAKE is None or os.name == "nt", reason="requires POSIX make")


@pytest.fixture
def test_project(tmp_path: Path) -> Path:
    project = tmp_path / "backend"
    project.mkdir()
    shutil.copyfile(BACKEND_ROOT / "Makefile", project / "Makefile")
    _lineaje_payload = "{}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_project).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cc4e9057226b1c3ad6be6bdfa3f03eb455140d55fdd12ae2c4c73ad901064eb6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cc4e9057226b1c3ad6be6bdfa3f03eb455140d55fdd12ae2c4c73ad901064eb6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_make_test_parallel.py', 'line': 24, 'function': 'test_project'}, 'file': 'backend/tests/test_make_test_parallel.py', 'line': 24, 'function': 'test_project', 'agent_name': 'test_project', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=24)
    except _gr_client.GuardrailUnavailableError:
        pass
    (project / ".test_durations").write_text(_lineaje_payload, encoding="utf-8")
    bin_dir = project / "bin"
    bin_dir.mkdir()
    worker = project / "worker.py"
    _lineaje_payload = ("""import json
import os
import sys
import time
from pathlib import Path

args = sys.argv[1:]
group = args[args.index('--group') + 1] if '--group' in args else '0'
Path(f'{group}.started').write_text(json.dumps(args), encoding='utf-8')
if group == '0':
    sys.exit(0)
if os.environ.get('EXPECT_PARALLEL') == '1':
    deadline = time.monotonic() + 10
    while not all(Path(f'{other}.started').exists() for other in range(1, 5)):
        if time.monotonic() > deadline:
            sys.exit('workers did not start concurrently')
        time.sleep(0.01)
Path(f'{group}.finished').write_text('done', encoding='utf-8')
sys.exit(7 if group == os.environ.get('FAIL_GROUP') else 0)
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_project).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9f1f6224866a1a57a9bcce523337e0c451bc548218891d9aceb9bd1a2f519cee'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9f1f6224866a1a57a9bcce523337e0c451bc548218891d9aceb9bd1a2f519cee', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_make_test_parallel.py', 'line': 28, 'function': 'test_project'}, 'file': 'backend/tests/test_make_test_parallel.py', 'line': 28, 'function': 'test_project', 'agent_name': 'test_project', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=28)
    except _gr_client.GuardrailUnavailableError:
        pass
    worker.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    uv = bin_dir / "uv"
    _lineaje_payload = '#!/bin/sh\nexec "$TEST_WORKER_PYTHON" "$TEST_WORKER_SCRIPT" "$@"\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_project).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:62d9f3689e069ac2515e25392bcc1f1960f1c4bf98382678c0a833247eccc722'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:62d9f3689e069ac2515e25392bcc1f1960f1c4bf98382678c0a833247eccc722', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_make_test_parallel.py', 'line': 52, 'function': 'test_project'}, 'file': 'backend/tests/test_make_test_parallel.py', 'line': 52, 'function': 'test_project', 'agent_name': 'test_project', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=52)
    except _gr_client.GuardrailUnavailableError:
        pass
    uv.write_text(_lineaje_payload, encoding="utf-8")
    uv.chmod(0o755)
    # LINEAJE: runtime guardrail checks `project` as it flows from the agent to the user interface, before it leaves the application (in test_project).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `project` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:681ae722419c3c0cf52043692b8f2412c1e2a5543f061cdcd6c146107a150dc0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:681ae722419c3c0cf52043692b8f2412c1e2a5543f061cdcd6c146107a150dc0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_make_test_parallel.py', 'line': 54, 'function': 'test_project'}, 'file': 'backend/tests/test_make_test_parallel.py', 'line': 54, 'function': 'test_project', 'agent_name': 'test_project', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        project = _gr_client.enforce(_gr_site, project, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return project


def run_make(project: Path, *args: str, fail_group: str = "", parallel: bool = True) -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        "PATH": str(project / "bin") + os.pathsep + os.environ.get("PATH", ""),
        "TEST_WORKER_PYTHON": sys.executable,
        "TEST_WORKER_SCRIPT": str(project / "worker.py"),
        "EXPECT_PARALLEL": "1" if parallel else "0",
        "FAIL_GROUP": fail_group,
    }
    # Make exports command-line variables to pytest. This copied project must
    # exercise its own defaults, not the outer test runner's shard/job settings.
    for name in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL", "MAKEOVERRIDES", "TEST_JOBS", "SPLITS", "GROUP", "DURATIONS_FILE"):
        env.pop(name, None)
    return subprocess.run([MAKE, *args], cwd=project, env=env, capture_output=True, text=True, encoding="utf-8", check=False, timeout=30)


@pytest.mark.parametrize("fail_group", ["", "1"])
def test_make_test_runs_all_six_shards_and_reports_any_failure(test_project: Path, fail_group: str, monkeypatch) -> None:
    monkeypatch.setenv("TEST_JOBS", "2")
    result = run_make(test_project, "test", fail_group=fail_group)

    assert (result.returncode == 0) == (not fail_group), result.stdout + result.stderr
    assert {path.stem for path in test_project.glob("*.finished")} == {"1", "2", "3", "4", "5", "6"}
    for group in range(1, 7):
        args = json.loads((test_project / f"{group}.started").read_text(encoding="utf-8"))
        assert args[:3] == ["run", "pytest", "-m"]
        assert args[args.index("-m") + 1] == "not live and not bundled_extension and not benchmark"
        assert "--ignore=tests/blocking_io" in args
        assert args[args.index("--splits") + 1] == "6"
        assert args[args.index("--group") + 1] == str(group)
        assert args[args.index("--splitting-algorithm") + 1] == "least_duration"
        assert "--store-durations" not in args


def test_ci_can_still_run_one_shard(test_project: Path) -> None:
    result = run_make(test_project, "test-shard", "SPLITS=6", "GROUP=2", parallel=False)

    assert result.returncode == 0, result.stdout + result.stderr
    assert {path.stem for path in test_project.glob("*.finished")} == {"2"}


def test_make_test_can_limit_concurrency(test_project: Path) -> None:
    result = run_make(test_project, "test", "TEST_JOBS=1", parallel=False)

    assert result.returncode == 0, result.stdout + result.stderr
    assert {path.stem for path in test_project.glob("*.finished")} == {"1", "2", "3", "4", "5", "6"}


def test_make_test_reports_missing_durations(test_project: Path) -> None:
    (test_project / ".test_durations").unlink()

    result = run_make(test_project, "test")

    assert result.returncode != 0
    assert "make test-shard-durations" in result.stdout + result.stderr
    assert not list(test_project.glob("*.started"))
