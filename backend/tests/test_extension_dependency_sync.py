"""Contracts for installing declared Python extensions in every startup mode."""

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
import re
import shutil
import subprocess
import tomllib
import zipfile
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
BACKEND_ROOT = REPO_ROOT / "backend"

_MAKE_ON_PATH = shutil.which("make") is not None
_skip_without_make = pytest.mark.skipif(
    not _MAKE_ON_PATH,
    reason="these contract tests dry-run the root Makefile through 'make -n'; GNU make is not installed on this host",
)


def _make_recipe(path: Path, target: str) -> str:
    content = path.read_text(encoding="utf-8")
    match = re.search(rf"^{re.escape(target)}:[^\n]*\n(?P<recipe>(?:\t[^\n]*\n)+)", content, re.MULTILINE)
    assert match is not None, f"missing {target!r} target in {path}"
    return match.group("recipe")


def test_extensions_dependency_group_is_part_of_the_default_sync() -> None:
    project = tomllib.loads((BACKEND_ROOT / "pyproject.toml").read_text(encoding="utf-8"))

    assert isinstance(project["dependency-groups"]["extensions"], list)
    assert set(project["tool"]["uv"]["default-groups"]) == {"dev", "extensions"}


def test_the_app_layer_declares_the_contract_package_it_imports_directly() -> None:
    """The app imports ``deerflow_extension_api`` itself, so it declares it.

    Only ``deerflow-harness`` guarantees the package transitively. That is the
    harness's own dependency to change, and the app's imports would break with
    it — the same argument the ``starlette`` entry in ``pyproject.toml`` spells
    out for a package FastAPI happens to pull in.
    """
    import ast

    importers = sorted(
        str(path.relative_to(BACKEND_ROOT))
        for path in (BACKEND_ROOT / "app").rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if (isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "deerflow_extension_api") or (isinstance(node, ast.Import) and any(alias.name.split(".")[0] == "deerflow_extension_api" for alias in node.names))
    )
    if not importers:
        pytest.skip("app no longer imports the contract package directly")

    project = tomllib.loads((BACKEND_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    declared = {re.split(r"[<>=!\[ ]", entry, maxsplit=1)[0] for entry in project["project"]["dependencies"]}

    assert "deerflow-extension-api" in declared, f"imported directly by {importers} but only guaranteed transitively"


def test_backend_make_targets_never_mutate_the_extension_lock() -> None:
    makefile = BACKEND_ROOT / "Makefile"

    assert "uv sync --locked" in _make_recipe(makefile, "install")
    for target in ("dev", "gateway"):
        recipe = _make_recipe(makefile, target)
        assert "uv run --locked uvicorn" in recipe, target
        assert "uv sync" not in recipe, target


def test_root_local_startup_syncs_the_locked_backend_before_runtime() -> None:
    root_install = _make_recipe(REPO_ROOT / "Makefile", "install")
    serve = (REPO_ROOT / "scripts" / "serve.sh").read_text(encoding="utf-8")

    assert "cd backend && uv sync --locked" in root_install
    sync_at = serve.find("uv sync --locked")
    runtime_at = serve.find("uv run --no-sync uvicorn app.gateway.app:app")
    assert sync_at != -1
    assert runtime_at > sync_at


def test_root_makefile_exposes_extension_management_commands() -> None:
    makefile = REPO_ROOT / "Makefile"

    install = _make_recipe(makefile, "extension-install")
    assert "deerflow extensions install" in install
    assert "--source-env __deerflow_extension_source__" in install
    assert "DEER_FLOW_EXTENSION_SOURCE" not in install
    assert "$(SOURCE)" not in install
    assert "uv run --frozen --no-group extensions" in install
    assert "--yes" not in install

    upgrade = _make_recipe(makefile, "extension-upgrade")
    assert "deerflow extensions upgrade" in upgrade
    assert "--source-env __deerflow_extension_source__" in upgrade
    assert "DEER_FLOW_EXTENSION_SOURCE" not in upgrade
    assert "$(SOURCE)" not in upgrade
    assert "uv run --frozen --no-group extensions" in upgrade
    assert "--yes" not in upgrade

    for target, command in (
        ("extension-list", "deerflow extensions list"),
        ("extension-enable", "deerflow extensions enable"),
        ("extension-disable", "deerflow extensions disable"),
        ("extension-remove", "deerflow extensions remove"),
    ):
        recipe = _make_recipe(makefile, target)
        assert command in recipe
        assert "uv run --frozen --no-group extensions" in recipe


def test_extension_management_bootstrap_does_not_resolve_a_broken_extension_source() -> None:
    makefile = REPO_ROOT / "Makefile"

    for target in (
        "extension-install",
        "extension-upgrade",
        "extension-list",
        "extension-enable",
        "extension-disable",
        "extension-remove",
    ):
        recipe = _make_recipe(makefile, target)
        assert "uv run --frozen --no-group extensions" in recipe, target
        assert "--locked" not in recipe, target


def test_frozen_management_bootstrap_installs_core_without_reading_a_missing_extension(
    tmp_path: Path,
) -> None:
    project = tmp_path / "backend"
    wheels = tmp_path / "wheels"
    project.mkdir()
    wheels.mkdir()

    def _write_wheel(distribution: str, module: str) -> Path:
        wheel = wheels / f"{distribution.replace('-', '_')}-1.0.0-py3-none-any.whl"
        dist_info = f"{distribution.replace('-', '_')}-1.0.0.dist-info"
        records = {
            f"{module}/__init__.py": "VALUE = 'installed'\n",
            f"{dist_info}/METADATA": f"Metadata-Version: 2.1\nName: {distribution}\nVersion: 1.0.0\n",
            f"{dist_info}/WHEEL": "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
        }
        records[f"{dist_info}/RECORD"] = "".join(f"{name},,\n" for name in (*records, f"{dist_info}/RECORD"))
        with zipfile.ZipFile(wheel, "w") as archive:
            for name, content in records.items():
                archive.writestr(name, content)
        # LINEAJE: runtime guardrail checks `wheel` as it flows from the agent to the user interface, before it leaves the application (in _write_wheel).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `wheel` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6f0c017c20373689f10e79819e6d5c06d494d96eb3522674aef05f5a1f87a922'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6f0c017c20373689f10e79819e6d5c06d494d96eb3522674aef05f5a1f87a922', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_extension_dependency_sync.py', 'line': 151, 'function': 'test_frozen_management_bootstrap_installs_core_without_reading_a_missing_extension._write_wheel'}, 'file': 'backend/tests/test_extension_dependency_sync.py', 'line': 151, 'function': '_write_wheel', 'agent_name': '_write_wheel', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            wheel = _gr_client.enforce(_gr_site, wheel, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return wheel

    core_wheel = _write_wheel("bootstrap-core", "bootstrap_core")
    missing_extension = _write_wheel("broken-extension", "broken_extension")
    _lineaje_payload = (f"""\
[project]
name = "bootstrap-host"
version = "0.0.0"
requires-python = ">=3.12"
dependencies = ["bootstrap-core @ {core_wheel.as_uri()}"]

[dependency-groups]
extensions = ["broken-extension @ {missing_extension.as_uri()}"]
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_frozen_management_bootstrap_installs_core_without_reading_a_missing_extension).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:83c6681ecd13dc67004689a4267f3b47dffa4f1c2046498437684f24a3884e6e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:83c6681ecd13dc67004689a4267f3b47dffa4f1c2046498437684f24a3884e6e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_dependency_sync.py', 'line': 155, 'function': 'test_frozen_management_bootstrap_installs_core_without_reading_a_missing_extension'}, 'file': 'backend/tests/test_extension_dependency_sync.py', 'line': 155, 'function': 'test_frozen_management_bootstrap_installs_core_without_reading_a_missing_extension', 'agent_name': 'test_frozen_management_bootstrap_installs_core_without_reading_a_missing_extension', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=155)
    except _gr_client.GuardrailUnavailableError:
        pass
    (project / "pyproject.toml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    environment = os.environ.copy()
    environment["UV_CACHE_DIR"] = str(tmp_path / "uv-cache")
    subprocess.run(["uv", "lock"], cwd=project, env=environment, check=True, capture_output=True)
    missing_extension.unlink()

    completed = subprocess.run(
        [
            "uv",
            "run",
            "--frozen",
            "--no-group",
            "extensions",
            "python",
            "-c",
            "import bootstrap_core; assert bootstrap_core.VALUE == 'installed'",
        ],
        cwd=project,
        env=environment,
        check=False,
        capture_output=True,
        text=True,
    )

    assert completed.returncode == 0, completed.stderr


def test_root_extension_shortcuts_are_cross_platform_and_keep_trust_confirmation() -> None:
    makefile = REPO_ROOT / "Makefile"

    for target in (
        "extension-install",
        "extension-upgrade",
        "extension-enable",
        "extension-disable",
        "extension-remove",
    ):
        recipe = _make_recipe(makefile, target)
        assert "test -n" not in recipe, target
        assert "usage: make" in recipe, target

    assert "--yes" not in _make_recipe(makefile, "extension-install")
    assert "--yes" not in _make_recipe(makefile, "extension-upgrade")


@_skip_without_make
def test_root_extension_shortcuts_reject_ambient_environment_arguments() -> None:
    environment = os.environ.copy()

    for target, variable in (
        ("extension-install", "SOURCE"),
        ("extension-upgrade", "SOURCE"),
        ("extension-enable", "NAME"),
    ):
        environment[variable] = "ambient-value"
        result = subprocess.run(
            ["make", "--no-print-directory", "-n", target],
            cwd=REPO_ROOT,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 2, target
        assert f"usage: make {target}" in result.stderr, target


@pytest.mark.parametrize(
    ("target", "variable", "env_option"),
    [
        ("extension-install", "SOURCE", "--source-env __deerflow_extension_source__"),
        ("extension-upgrade", "SOURCE", "--source-env __deerflow_extension_source__"),
        ("extension-enable", "NAME", "--name-env __deerflow_extension_name__"),
        ("extension-disable", "NAME", "--name-env __deerflow_extension_name__"),
        ("extension-remove", "NAME", "--name-env __deerflow_extension_name__"),
    ],
)
@_skip_without_make
def test_root_extension_shortcuts_keep_command_line_arguments_out_of_the_shell_recipe(
    target: str,
    variable: str,
    env_option: str,
) -> None:
    marker = "EXTENSION_WRAPPER_INJECTION"
    malicious_value = f'"; printf {marker}; #$(shell printf {marker})'

    result = subprocess.run(
        ["make", "--no-print-directory", "-n", target, f"{variable}={malicious_value}"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert marker not in result.stdout
    assert env_option in result.stdout
    assert "$DEER_FLOW_EXTENSION_" not in result.stdout
    assert "%DEER_FLOW_EXTENSION_" not in result.stdout


@pytest.mark.parametrize(
    ("target", "variable", "env_option"),
    [
        ("extension-install", "SOURCE", "--source-env __deerflow_extension_source__"),
        ("extension-upgrade", "SOURCE", "--source-env __deerflow_extension_source__"),
        ("extension-enable", "NAME", "--name-env __deerflow_extension_name__"),
        ("extension-disable", "NAME", "--name-env __deerflow_extension_name__"),
        ("extension-remove", "NAME", "--name-env __deerflow_extension_name__"),
    ],
)
@_skip_without_make
def test_root_extension_shortcuts_keep_values_out_of_the_cmd_recipe_on_windows(
    target: str,
    variable: str,
    env_option: str,
) -> None:
    marker = "EXTENSION_WRAPPER_INJECTION"
    malicious_value = f'"; printf {marker}; #$(shell printf {marker})'

    result = subprocess.run(
        [
            "make",
            "--no-print-directory",
            "-n",
            "OS=Windows_NT",
            target,
            f"{variable}={malicious_value}",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert marker not in result.stdout
    assert env_option in result.stdout
    assert "$DEER_FLOW_EXTENSION_" not in result.stdout
    assert "%DEER_FLOW_EXTENSION_" not in result.stdout


def test_docker_dev_entrypoint_syncs_the_lock_before_runtime() -> None:
    entrypoint = (REPO_ROOT / "docker" / "dev-entrypoint.sh").read_text(encoding="utf-8")

    sync_at = entrypoint.find("uv sync --locked --all-packages")
    runtime_at = entrypoint.find("uv run --no-sync uvicorn app.gateway.app:app")
    assert sync_at != -1
    assert runtime_at > sync_at


def test_docker_image_builds_from_the_lock_and_never_syncs_at_runtime() -> None:
    dockerfile = (BACKEND_ROOT / "Dockerfile").read_text(encoding="utf-8")
    production_compose = (REPO_ROOT / "docker" / "docker-compose.yaml").read_text(encoding="utf-8")

    assert "uv sync --locked --extra redis" in dockerfile
    assert "ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.11.1" in dockerfile
    assert dockerfile.count("uv run --no-sync uvicorn app.gateway.app:app") == 2
    assert "uv run --no-sync uvicorn app.gateway.app:app" in production_compose
    for compose_name in ("docker-compose.yaml", "docker-compose-dev.yaml"):
        compose = (REPO_ROOT / "docker" / compose_name).read_text(encoding="utf-8")
        assert "ghcr.io/astral-sh/uv:0.11.1" in compose


def test_docker_context_keeps_every_managed_extension_artifact() -> None:
    dockerignore = (REPO_ROOT / ".dockerignore").read_text(encoding="utf-8")

    reinclusion = "!backend/extensions/sources/**"
    assert reinclusion in dockerignore
    assert dockerignore.rfind(reinclusion) > dockerignore.rfind("*.md")
    assert dockerignore.rfind(reinclusion) > dockerignore.rfind("assets/")
    assert dockerignore.rfind(reinclusion) > dockerignore.rfind("*.so")


def test_docker_builder_can_resolve_locked_git_extensions() -> None:
    dockerfile = (BACKEND_ROOT / "Dockerfile").read_text(encoding="utf-8")

    builder_packages = re.search(
        r"apt-get install -y \\\n(?P<packages>.*?)    && mkdir -p /etc/apt/keyrings",
        dockerfile,
        re.DOTALL,
    )
    assert builder_packages is not None
    assert re.search(r"^\s*git\s+\\$", builder_packages.group("packages"), re.MULTILINE)
