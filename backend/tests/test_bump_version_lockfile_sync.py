"""Regression test: ``scripts/bump_version.sh`` must refresh ``backend/uv.lock``.

``RELEASING.md`` tells releasers that step 1 of a release is
``scripts/bump_version.sh <version>`` — "set all four fields at once, then
self-verify" — and ``verify_versions.sh`` agrees that the tree is consistent
afterwards. But ``backend/uv.lock`` records the root package's own version too
(uv normalizes ``2.1.0-rc0`` to ``2.1.0rc0``), and the script only rewrote
``pyproject.toml`` / ``package.json`` / ``Chart.yaml``. The documented release
step therefore left the lock pinned to the *previous* version.

Measured on ``3a862780`` (``main``, version ``2.1.0-rc0``) before this fix::

    $ scripts/bump_version.sh 2.2.0        # documented step, exits 0, self-verifies
    $ sed -n '/name = "deer-flow"/,+1p' backend/uv.lock
    name = "deer-flow"
    version = "2.1.0rc0"                   # still the old version
    $ cd backend && uv lock --check        # .github/workflows/lint-check.yml:59
    error: The lockfile at `uv.lock` needs to be updated, but `--check` was provided.

The release commit that the script claims is verified turns PR CI red, and
``uv sync --locked`` (``e2e-tests.yml``, ``jev-plugin-package.yml``) refuses the
tree. ``RELEASING.md`` only mentions the manual ``cd backend && uv lock`` step in
the pre-release section, so a normal release hit this every time.

The script now refreshes the lock itself and refuses to run without ``uv`` —
better an early error than a half-bumped tree whose lock CI rejects.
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


import os
import shutil
import stat
import subprocess
from pathlib import Path

import pytest
from support.shell import find_script_bash

REPO_ROOT = Path(__file__).resolve().parents[2]
SCRIPT_BASH = find_script_bash()

pytestmark = pytest.mark.skipif(
    SCRIPT_BASH is None or os.name == "nt",
    reason="the fake `uv` on PATH is an extensionless shebang script; Windows does not execute those",
)

# Minimal versions of the files bump_version.sh rewrites, plus the lock entries
# uv writes for the root package and the deerflow-harness workspace member. Only
# the fields the script touches are present, so a stray rewrite shows up as a diff.
PYPROJECT = '[project]\nname = "deer-flow"\nversion = "2.1.0-rc0"\n'
HARNESS_PYPROJECT = '[project]\nname = "deerflow-harness"\nversion = "2.1.0-rc0"\n'
PACKAGE_JSON = '{\n  "name": "deer-flow-frontend",\n  "version": "2.1.0-rc0",\n  "private": true\n}\n'
CHART = 'apiVersion: v2\nname: deer-flow\nversion: 2.1.0-rc0\nappVersion: "2.1.0-rc0"\n'
UV_LOCK = 'version = 1\n\n[[package]]\nname = "deer-flow"\nversion = "2.1.0rc0"\nsource = { virtual = "." }\n\n[[package]]\nname = "deerflow-harness"\nversion = "2.1.0rc0"\nsource = { editable = "packages/harness" }\n'

# Emulates the uv behavior the release flow depends on: `uv lock` records each
# workspace member's pyproject version in the lock, in uv's PEP 440 form (for
# these inputs that only means dropping the `-`), and `uv lock --check` (run by
# the verify_versions.sh self-check) fails while an entry lags. The invocation
# is logged so the test can tell whether the script called uv at all.
FAKE_UV = """#!/usr/bin/env python3
import re
import sys
from pathlib import Path

log = Path(__file__).with_name("uv-calls.log")
with log.open("a", encoding="utf-8") as handle:
    handle.write("uv " + " ".join(sys.argv[1:]) + "\\n")

args = sys.argv[1:]
if args not in (["lock"], ["lock", "--check"]):
    sys.exit(f"fake uv: unsupported invocation {args}")

root = Path.cwd()
lock_path = root / "uv.lock"
lock_text = lock_path.read_text(encoding="utf-8")

members = [("deer-flow", root / "pyproject.toml")]
harness = root / "packages" / "harness" / "pyproject.toml"
if harness.exists():
    members.append(("deerflow-harness", harness))

for name, pyproject in members:
    declared = re.search(r'(?m)^version\\s*=\\s*"([^"]+)"', pyproject.read_text(encoding="utf-8")).group(1)
    normalized = declared.replace("-", "")
    recorded = re.search(rf'(?m)^name = "{name}"\\nversion = "([^"]+)"', lock_text).group(1)
    if args == ["lock", "--check"]:
        if recorded != normalized:
            sys.exit("The lockfile at `uv.lock` needs to be updated, but `--check` was provided.")
    else:
        lock_text = lock_text.replace(
            f'name = "{name}"\\nversion = "{recorded}"',
            f'name = "{name}"\\nversion = "{normalized}"',
            1,
        )

if args == ["lock", "--check"]:
    sys.exit(0)
lock_path.write_text(lock_text, encoding="utf-8")
"""


def _write_sandbox(root: Path) -> Path:
    """Materialize a repo-shaped tree the scripts can run against."""
    (root / "scripts").mkdir(parents=True)
    (root / "backend" / "packages" / "harness").mkdir(parents=True)
    (root / "frontend").mkdir()
    (root / "deploy" / "helm" / "deer-flow").mkdir(parents=True)

    for name in ("bump_version.sh", "verify_versions.sh"):
        shutil.copy2(REPO_ROOT / "scripts" / name, root / "scripts" / name)

    (root / "backend" / "pyproject.toml").write_text(PYPROJECT, encoding="utf-8")
    (root / "backend" / "packages" / "harness" / "pyproject.toml").write_text(HARNESS_PYPROJECT, encoding="utf-8")
    (root / "backend" / "uv.lock").write_text(UV_LOCK, encoding="utf-8")
    (root / "frontend" / "package.json").write_text(PACKAGE_JSON, encoding="utf-8")
    (root / "deploy" / "helm" / "deer-flow" / "Chart.yaml").write_text(CHART, encoding="utf-8")
    return root


def _install_fake_uv(root: Path) -> Path:
    """Put a fake ``uv`` and the log it appends to on PATH."""
    bin_dir = root / "fake-bin"
    bin_dir.mkdir()
    uv = bin_dir / "uv"
    uv.write_text(FAKE_UV, encoding="utf-8")
    uv.chmod(uv.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    _lineaje_payload = ""
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _install_fake_uv).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8935aa30c144a724e080e49f9c2ae22f5db6b9ed43f010817a33988cdb39833b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8935aa30c144a724e080e49f9c2ae22f5db6b9ed43f010817a33988cdb39833b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bump_version_lockfile_sync.py', 'line': 129, 'function': '_install_fake_uv'}, 'file': 'backend/tests/test_bump_version_lockfile_sync.py', 'line': 129, 'function': '_install_fake_uv', 'agent_name': '_install_fake_uv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=129)
    except _gr_client.GuardrailUnavailableError:
        pass
    (bin_dir / "uv-calls.log").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `bin_dir` as it flows from the agent to the user interface, before it leaves the application (in _install_fake_uv).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `bin_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cb29360e5e7a01ebd3a7aba8052779a21215adb57df8a23858193ee4abda713c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cb29360e5e7a01ebd3a7aba8052779a21215adb57df8a23858193ee4abda713c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_bump_version_lockfile_sync.py', 'line': 130, 'function': '_install_fake_uv'}, 'file': 'backend/tests/test_bump_version_lockfile_sync.py', 'line': 130, 'function': '_install_fake_uv', 'agent_name': '_install_fake_uv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        bin_dir = _gr_client.enforce(_gr_site, bin_dir, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return bin_dir


def _run_bump(root: Path, version: str, path_prefix: Path | None = None, path: str | None = None) -> subprocess.CompletedProcess[str]:
    env = dict(os.environ)
    if path is not None:
        env["PATH"] = path
    elif path_prefix is not None:
        env["PATH"] = f"{path_prefix}{os.pathsep}{env.get('PATH', '')}"
    return subprocess.run(
        [SCRIPT_BASH, str(root / "scripts" / "bump_version.sh"), version],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _lock_version(root: Path) -> str:
    lock = (root / "backend" / "uv.lock").read_text(encoding="utf-8")
    return lock.split('version = "', 2)[1].split('"', 1)[0]


def test_bump_version_refreshes_the_lockfile(tmp_path: Path) -> None:
    """After the documented release step the lock records the new version."""
    root = _write_sandbox(tmp_path / "repo")
    bin_dir = _install_fake_uv(root)

    result = _run_bump(root, "2.2.0", path_prefix=bin_dir)

    assert result.returncode == 0, result.stderr
    assert _lock_version(root) == "2.2.0", "backend/uv.lock still pins the previous version"
    assert (root / "backend" / "pyproject.toml").read_text(encoding="utf-8") == PYPROJECT.replace("2.1.0-rc0", "2.2.0")
    assert (root / "backend" / "packages" / "harness" / "pyproject.toml").read_text(encoding="utf-8") == HARNESS_PYPROJECT.replace("2.1.0-rc0", "2.2.0"), "the deerflow-harness workspace member must move with the release"
    assert 'name = "deerflow-harness"\nversion = "2.2.0"' in (root / "backend" / "uv.lock").read_text(encoding="utf-8"), "uv rewrites the harness lock entry, and the script must let it"
    invocations = (bin_dir / "uv-calls.log").read_text(encoding="utf-8").splitlines()
    assert invocations and all(line.startswith("uv lock") for line in invocations), f"bump_version.sh never invoked uv lock: {invocations}"


def test_bump_version_normalizes_a_prerelease_into_the_lock(tmp_path: Path) -> None:
    """A prerelease keeps its `-rc` form in the sources and PEP 440 in the lock."""
    root = _write_sandbox(tmp_path / "repo")
    bin_dir = _install_fake_uv(root)

    result = _run_bump(root, "2.1.0-rc1", path_prefix=bin_dir)

    assert result.returncode == 0, result.stderr
    assert (root / "backend" / "pyproject.toml").read_text(encoding="utf-8") == PYPROJECT.replace("2.1.0-rc0", "2.1.0-rc1")
    assert (root / "backend" / "packages" / "harness" / "pyproject.toml").read_text(encoding="utf-8") == HARNESS_PYPROJECT.replace("2.1.0-rc0", "2.1.0-rc1")
    assert _lock_version(root) == "2.1.0rc1", "uv normalizes the prerelease in the lock, and the script must let it"


def test_bump_version_refuses_to_run_without_uv(tmp_path: Path) -> None:
    """Without uv the script fails before touching anything, instead of half-bumping."""
    root = _write_sandbox(tmp_path / "repo")
    # Keep every PATH entry that does not provide a `uv`, so the script still
    # finds awk/grep/sed/python3 and can only fail on the missing uv itself.
    without_uv = [entry for entry in os.environ.get("PATH", "").split(os.pathsep) if entry and not (Path(entry) / "uv").exists()]
    path = os.pathsep.join(without_uv)
    assert shutil.which("uv", path=path) is None, "test setup: uv is still reachable on PATH"
    assert shutil.which("awk", path=path) is not None, "test setup: awk must stay reachable"

    result = _run_bump(root, "2.2.0", path=path)

    assert result.returncode != 0, "a missing uv must be an error: the lock would stay stale"
    assert "uv" in (result.stderr + result.stdout)
    assert (root / "backend" / "pyproject.toml").read_text(encoding="utf-8") == PYPROJECT, "the script edited files before checking for uv"
    assert (root / "backend" / "packages" / "harness" / "pyproject.toml").read_text(encoding="utf-8") == HARNESS_PYPROJECT, "the script edited files before checking for uv"
    assert _lock_version(root) == "2.1.0rc0"
