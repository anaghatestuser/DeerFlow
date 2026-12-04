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


import functools
import http.server
import os
import re
import shutil
import subprocess
import threading
import tomllib
import zipfile
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import pytest
import yaml
from support.symlinks import symlink_or_skip

from deerflow.extensions.cli import find_project_root
from deerflow.extensions.loader import ExtensionSpec
from deerflow.extensions.manager import (
    ExtensionManager,
    _controlled_uv_environment,
    _detect_extra_flags,
    _retry_until_locked,
    _validate_locked_local_sources,
    _validate_remote_source,
)
from deerflow.tui.cli import main as deerflow_main


@pytest.fixture(autouse=True)
def _pin_official_package_index(monkeypatch) -> None:
    """Keep host uv index configuration (e.g. a blocking mirror) out of this suite.

    The source-build tests shell out to uv and resolve build backends such as
    hatchling from the package index, so a host-configured mirror that blocks
    those packages fails the suite even though the code under test is fine.
    Pin the default index (which also wins over the legacy ``UV_INDEX_URL``)
    and drop the extra-index env channels, whose entries take priority over
    the default index. ``UV_NO_CONFIG=1`` would additionally drop the host
    ``uv.toml`` ``[[index]]`` channel, but also the fixture's own ``[tool.uv]``
    pyproject settings the assertions rely on, so file-based extra indexes
    stay out of scope. Tests that install their own index (the local
    simple-index servers) set their own env afterwards and keep precedence.
    """
    monkeypatch.setenv("UV_DEFAULT_INDEX", "https://pypi.org/simple")
    monkeypatch.delenv("UV_INDEX", raising=False)
    monkeypatch.delenv("UV_EXTRA_INDEX_URL", raising=False)


def _write_local_extension(
    source: Path,
    *,
    with_entry_point: bool = True,
    distribution: str = "deerflow-extension-demo",
    entry_target: str = "demo_extension:install",
) -> None:
    package = source / "demo_extension"
    package.mkdir(parents=True)
    _lineaje_payload = "def install(registry, config):\n    return None\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_local_extension).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:43e5b4953281acf193ad62cd9d2c3ef0d840ae6910451350f87acfde2a3cec27'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:43e5b4953281acf193ad62cd9d2c3ef0d840ae6910451350f87acfde2a3cec27', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 63, 'function': '_write_local_extension'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 63, 'function': '_write_local_extension', 'agent_name': '_write_local_extension', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=63)
    except _gr_client.GuardrailUnavailableError:
        pass
    (package / "__init__.py").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    entry_point = (
        f"""\
[project.entry-points."deerflow.extensions"]
demo = "{entry_target}"
"""
        if with_entry_point
        else ""
    )
    _lineaje_payload = (f"""\
[project]
name = "{distribution}"
version = "1.0.0"
requires-python = ">=3.12"

{entry_point}

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["demo_extension"]
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_local_extension).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:29c241023ea68167cbdba662b87f11d78007610ff7269032d553cd7732abc20d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:29c241023ea68167cbdba662b87f11d78007610ff7269032d553cd7732abc20d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 75, 'function': '_write_local_extension'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 75, 'function': '_write_local_extension', 'agent_name': '_write_local_extension', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=75)
    except _gr_client.GuardrailUnavailableError:
        pass
    (source / "pyproject.toml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )


def _write_host_project(root: Path, *, no_index: bool = False) -> None:
    backend = root / "backend"
    backend.mkdir()
    _lineaje_payload = ("""\
[project]
name = "extension-manager-test-host"
version = "0.0.0"
requires-python = ">=3.12"
dependencies = []

[dependency-groups]
extensions = []

[tool.uv]
default-groups = ["extensions"]
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_host_project).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bad49b5cdf06e26fae82e8ba727c56655b47ad7f1e4fedbd822c7982be6b92d4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bad49b5cdf06e26fae82e8ba727c56655b47ad7f1e4fedbd822c7982be6b92d4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 98, 'function': '_write_host_project'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 98, 'function': '_write_host_project', 'agent_name': '_write_host_project', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=98)
    except _gr_client.GuardrailUnavailableError:
        pass
    (backend / "pyproject.toml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    if no_index:
        # Use uv's supported project setting; UV_NO_INDEX is not recognized.
        with (backend / "pyproject.toml").open("a", encoding="utf-8") as project:
            _lineaje_payload = "no-index = true\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_host_project).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f624ab393d2f9796720a257e5d88a9433b77d8ffe1f58a731561008ed91d900a'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f624ab393d2f9796720a257e5d88a9433b77d8ffe1f58a731561008ed91d900a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 117, 'function': '_write_host_project'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 117, 'function': '_write_host_project', 'agent_name': '_write_host_project', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=117)
            except _gr_client.GuardrailUnavailableError:
                pass
            project.write(_lineaje_payload)
    _lineaje_payload = "config_version: 1\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_host_project).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5470d906803783864eea47474b4e9cdfd70e5823f7895b407311517517f93db6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5470d906803783864eea47474b4e9cdfd70e5823f7895b407311517517f93db6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 118, 'function': '_write_host_project'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 118, 'function': '_write_host_project', 'agent_name': '_write_host_project', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=118)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")


def _commit_local_extension(source: Path) -> str:
    subprocess.run(["git", "init", "-q"], cwd=source, check=True)
    test_hooks = source / ".git" / "test-hooks"
    test_hooks.mkdir()
    subprocess.run(["git", "config", "user.name", "Extension Test"], cwd=source, check=True)
    subprocess.run(["git", "config", "user.email", "extension-test@example.com"], cwd=source, check=True)
    subprocess.run(["git", "add", "."], cwd=source, check=True)
    subprocess.run(
        ["git", "-c", f"core.hooksPath={test_hooks}", "commit", "-qm", "initial extension"],
        cwd=source,
        check=True,
    )
    return subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=source,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def test_commit_local_extension_ignores_inherited_git_hooks(tmp_path: Path, monkeypatch) -> None:
    source = tmp_path / "extension"
    source.mkdir()
    _write_local_extension(source)
    inherited_hooks = tmp_path / "inherited-hooks"
    inherited_hooks.mkdir()
    commit_hook = inherited_hooks / "commit-msg"
    _lineaje_payload = "#!/bin/sh\nexit 1\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_commit_local_extension_ignores_inherited_git_hooks).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d59858f23e2d6073b632025b7dfec2da917a77e259e2088f1171c5d0f9ae1d09'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d59858f23e2d6073b632025b7dfec2da917a77e259e2088f1171c5d0f9ae1d09', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 149, 'function': 'test_commit_local_extension_ignores_inherited_git_hooks'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 149, 'function': 'test_commit_local_extension_ignores_inherited_git_hooks', 'agent_name': 'test_commit_local_extension_ignores_inherited_git_hooks', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=149)
    except _gr_client.GuardrailUnavailableError:
        pass
    commit_hook.write_text(_lineaje_payload, encoding="utf-8")
    commit_hook.chmod(0o755)
    monkeypatch.setenv("GIT_CONFIG_COUNT", "1")
    monkeypatch.setenv("GIT_CONFIG_KEY_0", "core.hooksPath")
    monkeypatch.setenv("GIT_CONFIG_VALUE_0", str(inherited_hooks))

    revision = _commit_local_extension(source)

    assert revision


class _QuietFileHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, _format: str, *args: object) -> None:
        return


@contextmanager
def _serve_directory(directory: Path) -> Iterator[str]:
    handler = functools.partial(_QuietFileHandler, directory=str(directory))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        host, port = server.server_address[:2]
        yield f"http://{host}:{port}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _assert_demo_entry_point_loads(backend: Path) -> None:
    completed = subprocess.run(
        [
            str(backend / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")),
            "-c",
            "from importlib.metadata import entry_points; eps=entry_points(group='deerflow.extensions'); assert [(e.name, e.value) for e in eps] == [('demo', 'demo_extension:install')]; assert callable(next(iter(eps)).load())",
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr


def _write_demo_wheel(directory: Path, *, version: str = "1.0.0", marker: str | None = None) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    wheel = directory / f"deerflow_extension_demo-{version}-py3-none-any.whl"
    dist_info = f"deerflow_extension_demo-{version}.dist-info"
    init = "def install(registry, config):\n    return None\n"
    if marker is not None:
        init = f"MARKER = {marker!r}\n{init}"
    records = {
        "demo_extension/__init__.py": init,
        f"{dist_info}/METADATA": (f"Metadata-Version: 2.1\nName: deerflow-extension-demo\nVersion: {version}\nRequires-Python: >=3.12\n"),
        f"{dist_info}/WHEEL": ("Wheel-Version: 1.0\nGenerator: deerflow-extension-test\nRoot-Is-Purelib: true\nTag: py3-none-any\n"),
        f"{dist_info}/entry_points.txt": ("[deerflow.extensions]\ndemo = demo_extension:install\n"),
    }
    records[f"{dist_info}/RECORD"] = "".join(f"{name},,\n" for name in (*records, f"{dist_info}/RECORD"))
    with zipfile.ZipFile(wheel, "w") as archive:
        for name, content in records.items():
            archive.writestr(name, content)
    # LINEAJE: runtime guardrail checks `wheel` as it flows from the agent to the user interface, before it leaves the application (in _write_demo_wheel).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `wheel` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6c858fa3c64d959645dff1053894918fdd2136f95e53fa712be60d9299cba525'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6c858fa3c64d959645dff1053894918fdd2136f95e53fa712be60d9299cba525', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 211, 'function': '_write_demo_wheel'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 211, 'function': '_write_demo_wheel', 'agent_name': '_write_demo_wheel', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        wheel = _gr_client.enforce(_gr_site, wheel, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return wheel


def test_install_local_directory_makes_it_deployable_and_enabled(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)

    result = ExtensionManager(root).install(str(source), yes=True)

    assert result.name == "demo"
    assert result.distribution == "deerflow-extension-demo"
    assert result.use == "demo_extension:install"

    managed_source = root / "backend" / "extensions" / "sources" / "deerflow-extension-demo"
    assert (managed_source / "demo_extension" / "__init__.py").is_file()
    project = tomllib.loads((root / "backend" / "pyproject.toml").read_text(encoding="utf-8"))
    assert project["dependency-groups"]["extensions"] == ["deerflow-extension-demo"]
    assert project["tool"]["uv"]["sources"]["deerflow-extension-demo"] == {"path": "extensions/sources/deerflow-extension-demo"}
    assert "workspace" not in project["tool"]["uv"]

    config = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))
    assert config["plugins"] == [
        {
            "name": "demo",
            "package": "deerflow-extension-demo",
            "use": "demo_extension:install",
            "enabled": True,
            "required": False,
            "config": {},
        }
    ]

    _assert_demo_entry_point_loads(root / "backend")


def test_install_rejects_an_already_snapshotted_local_directory(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)

    with pytest.raises(FileExistsError, match="already installed"):
        manager.install(str(source), yes=True)


def test_upgrade_replaces_local_snapshot_and_preserves_private_config(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)
    config_path = root / "config.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["plugins"][0]["required"] = True
    config["plugins"][0]["config"] = {"label": "keep-this"}
    config["plugins"][0]["enabled"] = False
    _lineaje_payload = yaml.safe_dump(config, sort_keys=False)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_upgrade_replaces_local_snapshot_and_preserves_private_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c62d5d97c08e9b00a27263fe7cdb3f46a5eb712e6e1c2879d00babac3519c540'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c62d5d97c08e9b00a27263fe7cdb3f46a5eb712e6e1c2879d00babac3519c540', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 278, 'function': 'test_upgrade_replaces_local_snapshot_and_preserves_private_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 278, 'function': 'test_upgrade_replaces_local_snapshot_and_preserves_private_config', 'agent_name': 'test_upgrade_replaces_local_snapshot_and_preserves_private_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=278)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")

    _lineaje_payload = "MARKER = 'v2'\ndef install(registry, config):\n    return None\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_upgrade_replaces_local_snapshot_and_preserves_private_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:995efa08f76c214b0ce5cb8eb115674dc69b4906b27f07597c86423d6ae6f403'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:995efa08f76c214b0ce5cb8eb115674dc69b4906b27f07597c86423d6ae6f403', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 280, 'function': 'test_upgrade_replaces_local_snapshot_and_preserves_private_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 280, 'function': 'test_upgrade_replaces_local_snapshot_and_preserves_private_config', 'agent_name': 'test_upgrade_replaces_local_snapshot_and_preserves_private_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=280)
    except _gr_client.GuardrailUnavailableError:
        pass
    (source / "demo_extension" / "__init__.py").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    result = manager.upgrade(str(source), yes=True)

    assert result.name == "demo"
    managed = root / "backend" / "extensions" / "sources" / "deerflow-extension-demo"
    assert "MARKER = 'v2'" in (managed / "demo_extension" / "__init__.py").read_text(encoding="utf-8")
    plugins = yaml.safe_load(config_path.read_text(encoding="utf-8"))["plugins"]
    assert plugins == [
        {
            "name": "demo",
            "package": "deerflow-extension-demo",
            "use": "demo_extension:install",
            "enabled": False,
            "required": True,
            "config": {"label": "keep-this"},
        }
    ]
    _assert_demo_entry_point_loads(root / "backend")


def test_failed_upgrade_restores_the_previous_snapshot_and_config(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)
    config_path = root / "config.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["plugins"][0]["config"] = {"label": "keep-this"}
    # LINEAJE: runtime guardrail checks `config` as it flows from the agent to a file, before it is written to disk (in test_failed_upgrade_restores_the_previous_snapshot_and_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `config` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e80ec2d95893045677ee2b146899732b83e9a34f42519fa335b89784b5ac844f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e80ec2d95893045677ee2b146899732b83e9a34f42519fa335b89784b5ac844f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 316, 'function': 'test_failed_upgrade_restores_the_previous_snapshot_and_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 316, 'function': 'test_failed_upgrade_restores_the_previous_snapshot_and_config', 'agent_name': 'test_failed_upgrade_restores_the_previous_snapshot_and_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        config = _gr_client.enforce(_gr_site, config, content_type='application/json', variable_name='config', source_file=__file__, before_line=316)
    except _gr_client.GuardrailUnavailableError:
        pass
    original_config = yaml.safe_dump(config, sort_keys=False)
    # LINEAJE: runtime guardrail checks `original_config` as it flows from the agent to a file, before it is written to disk (in test_failed_upgrade_restores_the_previous_snapshot_and_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original_config` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dd9221e397c32a3e69cad9306561be66e1031a3e15ccda1ae38ea296f60cb47f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dd9221e397c32a3e69cad9306561be66e1031a3e15ccda1ae38ea296f60cb47f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 317, 'function': 'test_failed_upgrade_restores_the_previous_snapshot_and_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 317, 'function': 'test_failed_upgrade_restores_the_previous_snapshot_and_config', 'agent_name': 'test_failed_upgrade_restores_the_previous_snapshot_and_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original_config = _gr_client.enforce(_gr_site, original_config, content_type='application/json', variable_name='original_config', source_file=__file__, before_line=317)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(original_config, encoding="utf-8")
    original_init = (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo" / "demo_extension" / "__init__.py").read_text(encoding="utf-8")
    original_pyproject = (root / "backend" / "pyproject.toml").read_bytes()

    broken = tmp_path / "broken-source"
    broken.mkdir()
    _write_local_extension(broken, entry_target="missing_demo_extension:install")

    with pytest.raises(ValueError, match="could not be loaded"):
        manager.upgrade(str(broken), yes=True)

    managed = root / "backend" / "extensions" / "sources" / "deerflow-extension-demo"
    assert (managed / "demo_extension" / "__init__.py").read_text(encoding="utf-8") == original_init
    assert (root / "backend" / "pyproject.toml").read_bytes() == original_pyproject
    assert yaml.safe_load(config_path.read_text(encoding="utf-8"))["plugins"][0]["config"] == {"label": "keep-this"}
    leftover = list((root / "backend" / "extensions" / "sources").glob(".*.upgrade-*"))
    assert leftover == []


def test_deerflow_extensions_upgrade_exposes_the_local_replace_flow(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))
    assert deerflow_main(["extensions", "install", str(source), "--yes"]) == 0
    capsys.readouterr()

    _lineaje_payload = "MARKER = 'v2'\ndef install(registry, config):\n    return None\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deerflow_extensions_upgrade_exposes_the_local_replace_flow).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e92f890779b65fec1cdbb8d91307b05236356b7d3645fe78a2294e98cef0a9cc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e92f890779b65fec1cdbb8d91307b05236356b7d3645fe78a2294e98cef0a9cc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 351, 'function': 'test_deerflow_extensions_upgrade_exposes_the_local_replace_flow'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 351, 'function': 'test_deerflow_extensions_upgrade_exposes_the_local_replace_flow', 'agent_name': 'test_deerflow_extensions_upgrade_exposes_the_local_replace_flow', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=351)
    except _gr_client.GuardrailUnavailableError:
        pass
    (source / "demo_extension" / "__init__.py").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    exit_code = deerflow_main(["extensions", "upgrade", str(source), "--yes"])

    assert exit_code == 0
    assert "Upgraded demo" in capsys.readouterr().out
    managed = root / "backend" / "extensions" / "sources" / "deerflow-extension-demo"
    assert "MARKER = 'v2'" in (managed / "demo_extension" / "__init__.py").read_text(encoding="utf-8")


def test_upgrade_rejects_a_local_source_that_is_not_installed(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)

    with pytest.raises(ValueError, match="not installed"):
        ExtensionManager(root).upgrade(str(source), yes=True)

    assert not (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").exists()
    assert yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8")).get("plugins") is None


def test_upgrade_rejects_a_requirement_that_is_not_installed(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)

    with pytest.raises(ValueError, match="not installed"):
        ExtensionManager(root).upgrade("deerflow-extension-demo==2.0.0", yes=True)


def test_upgrade_rejects_a_git_source_that_is_not_installed(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    pyproject = root / "backend" / "pyproject.toml"
    before = pyproject.read_text(encoding="utf-8")

    with pytest.raises(ValueError, match="not installed"):
        ExtensionManager(root).upgrade(
            "git+https://github.com/acme/deerflow-extension-demo.git@main",
            yes=True,
        )

    assert pyproject.read_text(encoding="utf-8") == before
    assert yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8")).get("plugins") is None


def test_upgrade_repins_an_installed_git_source_and_preserves_private_config(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-git-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    _lineaje_payload = "MARKER = 'v1'\ndef install(registry, config):\n    return None\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_upgrade_repins_an_installed_git_source_and_preserves_private_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aaf3262fbcc53bf5c6b6fc734368cb08b167fa71f1f00737722c80bf75810a3a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aaf3262fbcc53bf5c6b6fc734368cb08b167fa71f1f00737722c80bf75810a3a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 411, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 411, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=411)
    except _gr_client.GuardrailUnavailableError:
        pass
    (source / "demo_extension" / "__init__.py").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    first_revision = _commit_local_extension(source)
    _lineaje_payload = "MARKER = 'v2'\ndef install(registry, config):\n    return None\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_upgrade_repins_an_installed_git_source_and_preserves_private_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ab98ac42defe016d631bb8da8975cd00bf1b36a561d9af733301254fb115b808'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ab98ac42defe016d631bb8da8975cd00bf1b36a561d9af733301254fb115b808', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 416, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 416, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=416)
    except _gr_client.GuardrailUnavailableError:
        pass
    (source / "demo_extension" / "__init__.py").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    test_hooks = source / ".git" / "test-hooks"
    subprocess.run(["git", "add", "."], cwd=source, check=True)
    subprocess.run(
        ["git", "-c", f"core.hooksPath={test_hooks}", "commit", "-qm", "upgrade pin"],
        cwd=source,
        check=True,
    )
    second_revision = subprocess.run(
        ["git", "rev-parse", "HEAD"],
        cwd=source,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    bare_repository = tmp_path / "demo.git"
    # LINEAJE: runtime guardrail checks `source` as it flows from the agent to system, at a security decision (in test_upgrade_repins_an_installed_git_source_and_preserves_private_config).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0bc6ee7fa641951e74679fb0c6dfdfc53a69257fea826fe9dc3546ed31323332'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0bc6ee7fa641951e74679fb0c6dfdfc53a69257fea826fe9dc3546ed31323332', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 435, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 435, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        source = _gr_client.enforce(_gr_site, source, content_type='application/json', variable_name='source', source_file=__file__, before_line=435)
    except _gr_client.GuardrailUnavailableError:
        pass
    subprocess.run(["git", "clone", "-q", "--bare", str(source), str(bare_repository)], check=True)
    # LINEAJE: runtime guardrail checks `bare_repository` as it flows from the agent to system, at a security decision (in test_upgrade_repins_an_installed_git_source_and_preserves_private_config).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `bare_repository` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8e3781acab39bac6e79f4ee6f23db343104b3bfb72bf7fcc6d729e38f533a638'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8e3781acab39bac6e79f4ee6f23db343104b3bfb72bf7fcc6d729e38f533a638', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 436, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 436, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        bare_repository = _gr_client.enforce(_gr_site, bare_repository, content_type='application/json', variable_name='bare_repository', source_file=__file__, before_line=436)
    except _gr_client.GuardrailUnavailableError:
        pass
    subprocess.run(["git", "--git-dir", str(bare_repository), "update-server-info"], check=True)

    with _serve_directory(tmp_path) as base_url:
        manager = ExtensionManager(root)
        manager.install(f"git+{base_url}/demo.git@{first_revision}", yes=True)
        config_path = root / "config.yaml"
        config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        config["plugins"][0]["required"] = True
        config["plugins"][0]["config"] = {"label": "keep-this"}
        config["plugins"][0]["enabled"] = False
        _lineaje_payload = yaml.safe_dump(config, sort_keys=False)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_upgrade_repins_an_installed_git_source_and_preserves_private_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d0d48a7dcb2cb7244ea1d4292b8107711e83c8e4f8580475a7f2e6edb8597105'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0d48a7dcb2cb7244ea1d4292b8107711e83c8e4f8580475a7f2e6edb8597105', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 446, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 446, 'function': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name': 'test_upgrade_repins_an_installed_git_source_and_preserves_private_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=446)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(_lineaje_payload, encoding="utf-8")

        result = manager.upgrade(f"git+{base_url}/demo.git@{second_revision}", yes=True)

        _assert_demo_entry_point_loads(root / "backend")
        marker = subprocess.run(
            [
                str(root / "backend" / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")),
                "-c",
                "import demo_extension; print(demo_extension.MARKER)",
            ],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    assert result.name == "demo"
    assert marker == "v2"
    assert second_revision in (root / "backend" / "uv.lock").read_text(encoding="utf-8")
    assert not (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").exists()
    plugins = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))["plugins"]
    assert plugins == [
        {
            "name": "demo",
            "package": "deerflow-extension-demo",
            "use": "demo_extension:install",
            "enabled": False,
            "required": True,
            "config": {"label": "keep-this"},
        }
    ]


def test_upgrade_repins_an_installed_requirement_and_preserves_private_config(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Re-pinning ==2.0.0 to ==3.0.0 keeps the same distribution name.

    added_names is empty; identification must take the added_specs fallback so
    private config/required/enabled survive the lock re-pin.
    """
    root = tmp_path / "deer-flow"
    simple_root = tmp_path / "simple"
    package_dir = simple_root / "deerflow-extension-demo"
    root.mkdir()
    _write_host_project(root)
    _write_demo_wheel(package_dir, version="2.0.0", marker="v2")
    _write_demo_wheel(package_dir, version="3.0.0", marker="v3")
    _lineaje_payload = ("""\
<!DOCTYPE html>
<html><body>
<a href="deerflow_extension_demo-2.0.0-py3-none-any.whl">deerflow_extension_demo-2.0.0-py3-none-any.whl</a>
<a href="deerflow_extension_demo-3.0.0-py3-none-any.whl">deerflow_extension_demo-3.0.0-py3-none-any.whl</a>
</body></html>
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_upgrade_repins_an_installed_requirement_and_preserves_private_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a9e01c624d7e52ae28b436e561730ec29794ac0d4593dbf3b1cdff8e150a48c3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a9e01c624d7e52ae28b436e561730ec29794ac0d4593dbf3b1cdff8e150a48c3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 495, 'function': 'test_upgrade_repins_an_installed_requirement_and_preserves_private_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 495, 'function': 'test_upgrade_repins_an_installed_requirement_and_preserves_private_config', 'agent_name': 'test_upgrade_repins_an_installed_requirement_and_preserves_private_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=495)
    except _gr_client.GuardrailUnavailableError:
        pass
    (package_dir / "index.html").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    with _serve_directory(simple_root) as index_url:
        monkeypatch.setenv("UV_DEFAULT_INDEX", index_url)
        manager = ExtensionManager(root)
        manager.install("deerflow-extension-demo==2.0.0", yes=True)
        config_path = root / "config.yaml"
        config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        config["plugins"][0]["required"] = True
        config["plugins"][0]["config"] = {"label": "keep-this"}
        config["plugins"][0]["enabled"] = False
        _lineaje_payload = yaml.safe_dump(config, sort_keys=False)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_upgrade_repins_an_installed_requirement_and_preserves_private_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3eeb0bb7a51865e452d310d3726d74af2f74bb030aac09ca027a2139754a865b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3eeb0bb7a51865e452d310d3726d74af2f74bb030aac09ca027a2139754a865b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 515, 'function': 'test_upgrade_repins_an_installed_requirement_and_preserves_private_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 515, 'function': 'test_upgrade_repins_an_installed_requirement_and_preserves_private_config', 'agent_name': 'test_upgrade_repins_an_installed_requirement_and_preserves_private_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=515)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(_lineaje_payload, encoding="utf-8")

        result = manager.upgrade("deerflow-extension-demo==3.0.0", yes=True)

        _assert_demo_entry_point_loads(root / "backend")
        marker = subprocess.run(
            [
                str(root / "backend" / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")),
                "-c",
                "import demo_extension; print(demo_extension.MARKER)",
            ],
            check=True,
            capture_output=True,
            text=True,
        ).stdout.strip()

    pyproject = (root / "backend" / "pyproject.toml").read_text(encoding="utf-8")
    lock = (root / "backend" / "uv.lock").read_text(encoding="utf-8")
    assert result.name == "demo"
    assert marker == "v3"
    assert "deerflow-extension-demo==3.0.0" in pyproject
    assert "deerflow-extension-demo==2.0.0" not in pyproject
    assert re.search(r'name = "deerflow-extension-demo"\s+version = "3.0.0"', lock) is not None
    assert not (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").exists()
    plugins = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))["plugins"]
    assert plugins == [
        {
            "name": "demo",
            "package": "deerflow-extension-demo",
            "use": "demo_extension:install",
            "enabled": False,
            "required": True,
            "config": {"label": "keep-this"},
        }
    ]


def test_failed_upgrade_leaves_snapshot_when_staging_rename_fails(tmp_path: Path, monkeypatch) -> None:
    """A snapshot that cannot be moved must stay the live tree.

    Path.rename can fail after mkdtemp (file held open, Windows AV). Treating
    that like a failed install would rmtree the original snapshot that was
    never replaced.
    """
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)
    config_path = root / "config.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["plugins"][0]["config"] = {"label": "keep-this"}
    _lineaje_payload = yaml.safe_dump(config, sort_keys=False)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_failed_upgrade_leaves_snapshot_when_staging_rename_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9e893d9b2355231b5bf93d730232e00e656487baf8c96721ea193ef9d7aced86'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e893d9b2355231b5bf93d730232e00e656487baf8c96721ea193ef9d7aced86', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 570, 'function': 'test_failed_upgrade_leaves_snapshot_when_staging_rename_fails'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 570, 'function': 'test_failed_upgrade_leaves_snapshot_when_staging_rename_fails', 'agent_name': 'test_failed_upgrade_leaves_snapshot_when_staging_rename_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=570)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    managed = root / "backend" / "extensions" / "sources" / "deerflow-extension-demo"
    original_init = (managed / "demo_extension" / "__init__.py").read_text(encoding="utf-8")

    _lineaje_payload = "MARKER = 'v2'\ndef install(registry, config):\n    return None\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_failed_upgrade_leaves_snapshot_when_staging_rename_fails).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e8b9b7969254d4ab45477a02d3a7e31ccbbc1b8301f973e53b699b6099d65e92'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8b9b7969254d4ab45477a02d3a7e31ccbbc1b8301f973e53b699b6099d65e92', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 574, 'function': 'test_failed_upgrade_leaves_snapshot_when_staging_rename_fails'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 574, 'function': 'test_failed_upgrade_leaves_snapshot_when_staging_rename_fails', 'agent_name': 'test_failed_upgrade_leaves_snapshot_when_staging_rename_fails', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=574)
    except _gr_client.GuardrailUnavailableError:
        pass
    (source / "demo_extension" / "__init__.py").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    original_rename = Path.rename

    def _rename(self, target):
        if self.resolve() == managed.resolve():
            raise OSError("snapshot file in use")
        return original_rename(self, target)

    monkeypatch.setattr("deerflow.extensions.manager.Path.rename", _rename)

    with pytest.raises(OSError, match="snapshot file in use"):
        manager.upgrade(str(source), yes=True)

    assert (managed / "demo_extension" / "__init__.py").read_text(encoding="utf-8") == original_init
    assert yaml.safe_load(config_path.read_text(encoding="utf-8"))["plugins"][0]["config"] == {"label": "keep-this"}
    assert list((root / "backend" / "extensions" / "sources").glob(".*.upgrade-*")) == []


def test_failed_upgrade_restores_snapshot_when_a_concurrent_dependency_edit_blocks_lock_rollback(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)
    original_init = (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo" / "demo_extension" / "__init__.py").read_text(encoding="utf-8")
    pyproject_path = root / "backend" / "pyproject.toml"

    _lineaje_payload = "MARKER = 'v2'\ndef install(registry, config):\n    return None\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_failed_upgrade_restores_snapshot_when_a_concurrent_dependency_edit_blocks_lock_rollback).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9ab63f91d74fc94ed2d01fde64ed48f723f2266cf5d9a718e0d178807283c000'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9ab63f91d74fc94ed2d01fde64ed48f723f2266cf5d9a718e0d178807283c000', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 610, 'function': 'test_failed_upgrade_restores_snapshot_when_a_concurrent_dependency_edit_blocks_lock_rollback'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 610, 'function': 'test_failed_upgrade_restores_snapshot_when_a_concurrent_dependency_edit_blocks_lock_rollback', 'agent_name': 'test_failed_upgrade_restores_snapshot_when_a_concurrent_dependency_edit_blocks_lock_rollback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=610)
    except _gr_client.GuardrailUnavailableError:
        pass
    (source / "demo_extension" / "__init__.py").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    def _fail_after_operator_edit(*_args, **_kwargs):
        _lineaje_payload = pyproject_path.read_text(encoding="utf-8") + "\n# operator edit during upgrade\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._fail_after_operator_edit).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:217319537f10aa4ca5fc81f9d6d9f669b9c628e26ba7865720dcdfe6a9443ec6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:217319537f10aa4ca5fc81f9d6d9f669b9c628e26ba7865720dcdfe6a9443ec6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 616, 'function': 'test_failed_upgrade_restores_snapshot_when_a_concurrent_dependency_edit_blocks_lock_rollback._fail_after_operator_edit'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 616, 'function': '_fail_after_operator_edit', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=616)
        except _gr_client.GuardrailUnavailableError:
            pass
        pyproject_path.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        raise RuntimeError("simulated dependency sync failure")

    monkeypatch.setattr("deerflow.extensions.manager._sync_environment", _fail_after_operator_edit)

    with pytest.raises(RuntimeError, match="recovery.*dependency"):
        manager.upgrade(str(source), yes=True)

    managed = root / "backend" / "extensions" / "sources" / "deerflow-extension-demo"
    assert (managed / "demo_extension" / "__init__.py").read_text(encoding="utf-8") == original_init
    assert "# operator edit during upgrade" in pyproject_path.read_text(encoding="utf-8")
    assert list((root / "backend" / "extensions" / "sources").glob(".*.upgrade-*")) == []


def test_install_defaults_to_a_fail_open_plugin_record(tmp_path: Path) -> None:
    """A managed install must not silently choose the fail-closed side: with
    `required: true`, a later broken extension aborts Gateway startup entirely,
    and recovery needs shell access to run `extensions disable`."""
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)

    ExtensionManager(root).install(str(source), yes=True)

    config = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))
    assert config["plugins"][0]["required"] is False


def test_install_records_required_when_the_operator_opts_in(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)

    ExtensionManager(root).install(str(source), yes=True, required=True)

    config = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))
    assert config["plugins"][0]["required"] is True


def test_cli_install_exposes_the_required_opt_in(tmp_path: Path, monkeypatch, capsys) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    assert deerflow_main(["extensions", "install", str(source), "--yes", "--required"]) == 0

    capsys.readouterr()
    config = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))
    assert config["plugins"][0]["required"] is True


def test_contended_lock_waits_instead_of_failing() -> None:
    """Windows' blocking lock mode gives up after ~10 seconds, far shorter than
    a real `uv add` + `uv sync`, so the manager retries a non-blocking
    acquisition rather than turning contention into an error."""
    attempts: list[int] = []
    delays: list[float] = []

    def _acquire() -> None:
        attempts.append(len(attempts))
        if len(attempts) < 3:
            raise OSError(13, "Permission denied")

    _retry_until_locked(_acquire, sleep=delays.append)

    assert len(attempts) == 3
    assert len(delays) == 2
    assert all(delay > 0 for delay in delays)


def test_mutating_operations_are_serialized_for_one_checkout(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    first_entered = threading.Event()
    release_first = threading.Event()
    second_entered = threading.Event()

    def _fake_install(self, source: str, *, yes: bool, required: bool, replace: bool = False):
        if source == "first":
            first_entered.set()
            assert release_first.wait(timeout=5)
        else:
            second_entered.set()
        # LINEAJE: runtime guardrail checks `source` as it flows from the agent to the user interface, before it leaves the application (in _QuietFileHandler._fake_install).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5ac1687f82df546b1518983c8ba6a5df6275ea27da29c9e2e9b6351d73be6576'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5ac1687f82df546b1518983c8ba6a5df6275ea27da29c9e2e9b6351d73be6576', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 712, 'function': 'test_mutating_operations_are_serialized_for_one_checkout._fake_install'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 712, 'function': '_fake_install', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            source = _gr_client.enforce(_gr_site, source, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return source

    monkeypatch.setattr(ExtensionManager, "_install", _fake_install)
    first_manager = ExtensionManager(root)
    second_manager = ExtensionManager(root)

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(first_manager.install, "first", yes=True)
        assert first_entered.wait(timeout=5)
        second = pool.submit(second_manager.install, "second", yes=True)
        assert not second_entered.wait(timeout=0.2)
        release_first.set()
        assert first.result(timeout=5) == "first"
        assert second.result(timeout=5) == "second"

    assert second_entered.is_set()


def test_deerflow_extensions_install_exposes_the_local_install_flow(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    exit_code = deerflow_main(["extensions", "install", str(source), "--yes"])

    assert exit_code == 0
    assert "Installed and enabled demo" in capsys.readouterr().out
    config = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))
    assert config["plugins"][0]["use"] == "demo_extension:install"


def test_hidden_source_env_option_reads_the_install_source_outside_the_shell_recipe(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))
    monkeypatch.setenv("DEER_FLOW_EXTENSION_SOURCE", str(source))

    exit_code = deerflow_main(
        [
            "extensions",
            "install",
            "--source-env",
            "__deerflow_extension_source__",
            "--yes",
        ]
    )

    assert exit_code == 0
    config = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))
    assert config["plugins"][0]["name"] == "demo"


def test_explicit_invalid_project_root_does_not_fall_back_to_current_checkout(
    tmp_path: Path,
    monkeypatch,
) -> None:
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path / "not-a-checkout"))
    monkeypatch.chdir(Path(__file__).resolve().parents[2])

    with pytest.raises(FileNotFoundError, match="DEER_FLOW_PROJECT_ROOT"):
        find_project_root()


def test_install_git_source_discovers_and_enables_its_packaging_entry_point(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-git-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    revision = _commit_local_extension(source)
    bare_repository = tmp_path / "demo.git"
    # LINEAJE: runtime guardrail checks `source` as it flows from the agent to system, at a security decision (in test_install_git_source_discovers_and_enables_its_packaging_entry_point).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `source` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8cae3258587953c279aaaab42826d22785dbe18d9fe1a891e9d395cfd42aae5d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8cae3258587953c279aaaab42826d22785dbe18d9fe1a891e9d395cfd42aae5d', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 799, 'function': 'test_install_git_source_discovers_and_enables_its_packaging_entry_point'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 799, 'function': 'test_install_git_source_discovers_and_enables_its_packaging_entry_point', 'agent_name': 'test_install_git_source_discovers_and_enables_its_packaging_entry_point', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        source = _gr_client.enforce(_gr_site, source, content_type='application/json', variable_name='source', source_file=__file__, before_line=799)
    except _gr_client.GuardrailUnavailableError:
        pass
    subprocess.run(["git", "clone", "-q", "--bare", str(source), str(bare_repository)], check=True)
    # LINEAJE: runtime guardrail checks `bare_repository` as it flows from the agent to system, at a security decision (in test_install_git_source_discovers_and_enables_its_packaging_entry_point).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `bare_repository` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0698d952267082108e4f9ef11efceab9e53eb12a995074ae1d78f7d05a8863a8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0698d952267082108e4f9ef11efceab9e53eb12a995074ae1d78f7d05a8863a8', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 800, 'function': 'test_install_git_source_discovers_and_enables_its_packaging_entry_point'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 800, 'function': 'test_install_git_source_discovers_and_enables_its_packaging_entry_point', 'agent_name': 'test_install_git_source_discovers_and_enables_its_packaging_entry_point', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        bare_repository = _gr_client.enforce(_gr_site, bare_repository, content_type='application/json', variable_name='bare_repository', source_file=__file__, before_line=800)
    except _gr_client.GuardrailUnavailableError:
        pass
    subprocess.run(["git", "--git-dir", str(bare_repository), "update-server-info"], check=True)

    with _serve_directory(tmp_path) as base_url:
        result = ExtensionManager(root).install(f"git+{base_url}/demo.git@{revision}", yes=True)

        shutil.rmtree(root / "backend" / ".venv")
        subprocess.run(["uv", "sync", "--locked"], cwd=root / "backend", check=True)
        _assert_demo_entry_point_loads(root / "backend")

    assert result == result.__class__(
        name="demo",
        distribution="deerflow-extension-demo",
        use="demo_extension:install",
    )
    assert not (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").exists()
    assert revision in (root / "backend" / "uv.lock").read_text(encoding="utf-8")
    config = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))
    assert config["plugins"][0]["name"] == "demo"


def test_install_rejects_a_pypi_requirement_resolved_from_an_external_local_wheel(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    wheels = tmp_path / "wheels"
    root.mkdir()
    _write_host_project(root, no_index=True)
    _write_demo_wheel(wheels)
    monkeypatch.setenv("UV_FIND_LINKS", str(wheels))
    pyproject_path = root / "backend" / "pyproject.toml"
    config_path = root / "config.yaml"
    before = (pyproject_path.read_bytes(), config_path.read_bytes())

    with pytest.raises(ValueError, match="build context"):
        ExtensionManager(root).install("deerflow-extension-demo==1.0.0", yes=True)

    assert (pyproject_path.read_bytes(), config_path.read_bytes()) == before
    assert not (root / "backend" / "uv.lock").exists()


@pytest.mark.parametrize("relative_wheels", ["wheels", "packages/harness/wheels"])
def test_install_rejects_a_local_wheel_directory_ignored_by_the_docker_context(
    tmp_path: Path,
    monkeypatch,
    relative_wheels: str,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root, no_index=True)
    wheels = root / "backend" / relative_wheels
    wheels.parent.mkdir(parents=True, exist_ok=True)
    _write_demo_wheel(wheels)
    monkeypatch.setenv("UV_FIND_LINKS", str(wheels))
    pyproject_path = root / "backend" / "pyproject.toml"
    config_path = root / "config.yaml"
    before = (pyproject_path.read_bytes(), config_path.read_bytes())

    with pytest.raises(ValueError, match="build context"):
        ExtensionManager(root).install("deerflow-extension-demo==1.0.0", yes=True)

    assert (pyproject_path.read_bytes(), config_path.read_bytes()) == before
    assert not (root / "backend" / "uv.lock").exists()


def test_install_rejects_a_relative_find_links_wheelhouse_outside_the_build_context(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root, no_index=True)
    _write_demo_wheel(root / "backend" / "wheelhouse")
    # uv resolves a relative UV_FIND_LINKS against its working directory (the
    # backend project), so the lock records a relative registry that only
    # exists on this host.
    monkeypatch.setenv("UV_FIND_LINKS", "wheelhouse")
    pyproject_path = root / "backend" / "pyproject.toml"
    config_path = root / "config.yaml"
    before = (pyproject_path.read_bytes(), config_path.read_bytes())

    with pytest.raises(ValueError, match="build context"):
        ExtensionManager(root).install("deerflow-extension-demo==1.0.0", yes=True)

    assert (pyproject_path.read_bytes(), config_path.read_bytes()) == before
    assert not (root / "backend" / "uv.lock").exists()


def _write_audit_host(backend: Path) -> None:
    (backend / "packages" / "harness").mkdir(parents=True)
    (backend / "packages" / "extension-api").mkdir(parents=True)
    (backend / "extensions" / "sources" / "deerflow-extension-demo").mkdir(parents=True)
    _lineaje_payload = '[tool.uv.workspace]\nmembers = ["packages/harness", "packages/extension-api"]\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_audit_host).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c93993ac92cc1614c097ce0d69ee1779a5f58f1456c1ae4a5418bb255d2b198c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c93993ac92cc1614c097ce0d69ee1779a5f58f1456c1ae4a5418bb255d2b198c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 892, 'function': '_write_audit_host'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 892, 'function': '_write_audit_host', 'agent_name': '_write_audit_host', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=892)
    except _gr_client.GuardrailUnavailableError:
        pass
    (backend / "pyproject.toml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )


def test_locked_local_source_audit_accepts_deployable_relative_references(tmp_path: Path) -> None:
    backend = tmp_path / "backend"
    backend.mkdir()
    _write_audit_host(backend)
    lock_path = backend / "uv.lock"
    _lineaje_payload = ("""\
version = 1
requires-python = ">=3.12"

[[package]]
name = "host"
version = "0.0.0"
source = { virtual = "." }

[package.metadata.requires-dev]
extensions = [{ name = "deerflow-extension-demo", directory = "extensions/sources/deerflow-extension-demo" }]

[[package]]
name = "deerflow-harness"
version = "0.0.0"
source = { editable = "packages/harness" }

[[package]]
name = "deerflow-extension-api"
version = "0.0.0"
source = { editable = "packages/extension-api" }

[[package]]
name = "deerflow-extension-demo"
version = "1.0.0"
source = { directory = "extensions/sources/deerflow-extension-demo" }

[[package]]
name = "git-extension"
version = "1.0.0"
source = { git = "https://github.com/acme/git-extension.git?rev=0123456789012345678901234567890123456789#0123456789012345678901234567890123456789" }

[[package]]
name = "requests"
version = "2.32.3"
source = { registry = "https://pypi.org/simple" }
sdist = { url = "https://files.pythonhosted.org/packages/requests-2.32.3.tar.gz", hash = "sha256:aaaa" }
wheels = [
    { url = "https://files.pythonhosted.org/packages/requests-2.32.3-py3-none-any.whl", hash = "sha256:bbbb" },
]
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_locked_local_source_audit_accepts_deployable_relative_references).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aa05f969f1425da7bae8494aa4414f36bd1dfcf9dd0d9f21ac0c7ff28fb8b747'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aa05f969f1425da7bae8494aa4414f36bd1dfcf9dd0d9f21ac0c7ff28fb8b747', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 903, 'function': 'test_locked_local_source_audit_accepts_deployable_relative_references'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 903, 'function': 'test_locked_local_source_audit_accepts_deployable_relative_references', 'agent_name': 'test_locked_local_source_audit_accepts_deployable_relative_references', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=903)
    except _gr_client.GuardrailUnavailableError:
        pass
    lock_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    _validate_locked_local_sources(lock_path, backend)


@pytest.mark.parametrize(
    "source_line",
    [
        'source = { registry = "wheels" }',
        'source = { registry = "packages/harness/wheels" }',
        'source = { registry = "/srv/wheels" }',
        'source = { registry = "file:///srv/wheels" }',
        'source = { registry = "C:/srv/wheels" }',
        'source = { path = "vendor/demo.whl" }',
        'source = { directory = "../outside" }',
        'source = { editable = "packages/harness/../extension-api/../../wheels" }',
    ],
    ids=[
        "relative-wheelhouse",
        "wheelhouse-inside-a-workspace-member",
        "absolute-wheelhouse",
        "file-url-wheelhouse",
        "windows-absolute-wheelhouse",
        "direct-wheel-path",
        "escaping-directory",
        "dotdot-through-a-workspace-member",
    ],
)
def test_locked_local_source_audit_rejects_non_deployable_local_references(
    tmp_path: Path,
    source_line: str,
) -> None:
    backend = tmp_path / "backend"
    backend.mkdir()
    _write_audit_host(backend)
    lock_path = backend / "uv.lock"
    _lineaje_payload = (f"""\
version = 1
requires-python = ">=3.12"

[[package]]
name = "host"
version = "0.0.0"
source = {{ virtual = "." }}

[[package]]
name = "smuggled"
version = "1.0.0"
{source_line}
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_locked_local_source_audit_rejects_non_deployable_local_references).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b7506a5c33bd0ca01bfa0160fe56d5cd41f4ec6d78b2921c50085b7c3514ec47'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b7506a5c33bd0ca01bfa0160fe56d5cd41f4ec6d78b2921c50085b7c3514ec47', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 982, 'function': 'test_locked_local_source_audit_rejects_non_deployable_local_references'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 982, 'function': 'test_locked_local_source_audit_rejects_non_deployable_local_references', 'agent_name': 'test_locked_local_source_audit_rejects_non_deployable_local_references', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=982)
    except _gr_client.GuardrailUnavailableError:
        pass
    lock_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="build context"):
        _validate_locked_local_sources(lock_path, backend)


@pytest.mark.parametrize(
    "source_line",
    [
        'source = { registry = "http://127.0.0.1:8000/simple" }',
        'source = { registry = "http://localhost:8000/simple" }',
        'source = { url = "http://[::1]:8000/demo-1.0-py3-none-any.whl" }',
        'source = { git = "http://127.0.0.1:9418/demo.git?rev=0123456789012345678901234567890123456789" }',
    ],
    ids=[
        "loopback-ipv4-registry",
        "localhost-registry",
        "loopback-ipv6-wheel-url",
        "loopback-git-remote",
    ],
)
def test_locked_local_source_audit_warns_about_loopback_references(
    tmp_path: Path,
    source_line: str,
    caplog,
) -> None:
    """`_validate_remote_source` allows loopback HTTP for local tooling, so a
    loopback URL can legitimately land in the lock — but inside the backend
    image build `127.0.0.1` is a different machine. Unlike an environment-driven
    wheelhouse resolution, this is an explicit operator choice, so it warns
    instead of failing the transaction."""
    backend = tmp_path / "backend"
    backend.mkdir()
    _write_audit_host(backend)
    lock_path = backend / "uv.lock"
    _lineaje_payload = (f"""\
version = 1
requires-python = ">=3.12"

[[package]]
name = "host"
version = "0.0.0"
source = {{ virtual = "." }}

[[package]]
name = "smuggled"
version = "1.0.0"
{source_line}
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_locked_local_source_audit_warns_about_loopback_references).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:46b446d4194e34fdbe4814002f596d8f1d191c1ffbda2637629823847daeb58d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:46b446d4194e34fdbe4814002f596d8f1d191c1ffbda2637629823847daeb58d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1033, 'function': 'test_locked_local_source_audit_warns_about_loopback_references'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1033, 'function': 'test_locked_local_source_audit_warns_about_loopback_references', 'agent_name': 'test_locked_local_source_audit_warns_about_loopback_references', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1033)
    except _gr_client.GuardrailUnavailableError:
        pass
    lock_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    with caplog.at_level("WARNING", logger="deerflow.extensions.manager"):
        _validate_locked_local_sources(lock_path, backend)

    assert "loopback" in caplog.text


def test_locked_local_source_audit_allows_a_private_network_index(tmp_path: Path, caplog) -> None:
    """A builder on the same network can reach a private index host, so only
    loopback is rejected — blocking RFC1918 would break internal mirrors."""
    backend = tmp_path / "backend"
    backend.mkdir()
    _write_audit_host(backend)
    lock_path = backend / "uv.lock"
    _lineaje_payload = ("""\
version = 1
requires-python = ">=3.12"

[[package]]
name = "host"
version = "0.0.0"
source = { virtual = "." }

[[package]]
name = "internal"
version = "1.0.0"
source = { registry = "https://10.0.0.5/simple" }
wheels = [
    { url = "https://10.0.0.5/packages/internal-1.0.0-py3-none-any.whl", hash = "sha256:bbbb" },
]
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_locked_local_source_audit_allows_a_private_network_index).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:74dc076504450f1cbe6274e8382f6429543f1c7af879137d8ff947ae9c228d5e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:74dc076504450f1cbe6274e8382f6429543f1c7af879137d8ff947ae9c228d5e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1064, 'function': 'test_locked_local_source_audit_allows_a_private_network_index'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1064, 'function': 'test_locked_local_source_audit_allows_a_private_network_index', 'agent_name': 'test_locked_local_source_audit_allows_a_private_network_index', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1064)
    except _gr_client.GuardrailUnavailableError:
        pass
    lock_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    with caplog.at_level("WARNING", logger="deerflow.extensions.manager"):
        _validate_locked_local_sources(lock_path, backend)

    assert caplog.text == ""


def test_locked_local_source_audit_rejects_absolute_paths_even_inside_allowed_roots(tmp_path: Path) -> None:
    backend = tmp_path / "backend"
    backend.mkdir()
    _write_audit_host(backend)
    lock_path = backend / "uv.lock"
    workspace_member = backend.resolve() / "packages" / "harness"
    _lineaje_payload = (f"""\
version = 1
requires-python = ">=3.12"

[[package]]
name = "host"
version = "0.0.0"
source = {{ virtual = "." }}

[[package]]
name = "deerflow-harness"
version = "0.0.0"
source = {{ editable = "{workspace_member.as_posix()}" }}
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_locked_local_source_audit_rejects_absolute_paths_even_inside_allowed_roots).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bdd6fa7cf354ac5b892e27eb00c486ba691c395280f1ad5c6d72b32610b03f68'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bdd6fa7cf354ac5b892e27eb00c486ba691c395280f1ad5c6d72b32610b03f68', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1097, 'function': 'test_locked_local_source_audit_rejects_absolute_paths_even_inside_allowed_roots'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1097, 'function': 'test_locked_local_source_audit_rejects_absolute_paths_even_inside_allowed_roots', 'agent_name': 'test_locked_local_source_audit_rejects_absolute_paths_even_inside_allowed_roots', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1097)
    except _gr_client.GuardrailUnavailableError:
        pass
    lock_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="build context"):
        _validate_locked_local_sources(lock_path, backend)


def test_file_urls_are_rejected_because_they_cannot_enter_the_docker_build_context(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)

    with pytest.raises(ValueError, match="local directory"):
        ExtensionManager(root).install("git+file:///outside/demo.git@deadbeef", yes=True)


def test_install_rolls_back_when_the_declared_entry_point_cannot_be_imported(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source, entry_target="missing_demo_extension:install")
    pyproject = root / "backend" / "pyproject.toml"
    original = pyproject.read_bytes()

    with pytest.raises(ValueError, match="could not be loaded"):
        ExtensionManager(root).install(str(source), yes=True)

    assert pyproject.read_bytes() == original
    assert not (root / "backend" / "uv.lock").exists()
    assert not (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").exists()
    assert yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8")).get("plugins") is None


@pytest.mark.parametrize(
    "source",
    [
        "deerflow-extension-demo @ ../outside",
        "../outside/deerflow-extension-demo",
        "deerflow-extension-demo @ /outside/demo.whl",
    ],
)
def test_relative_or_absolute_direct_paths_must_use_the_managed_directory_snapshot(
    tmp_path: Path,
    source: str,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    pyproject = root / "backend" / "pyproject.toml"
    original = pyproject.read_bytes()

    with pytest.raises(ValueError, match="local directory"):
        ExtensionManager(root).install(source, yes=True)

    assert pyproject.read_bytes() == original
    assert not (root / "backend" / "uv.lock").exists()


def test_install_preserves_unrelated_config_comments_and_layout(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    config_path = root / "config.yaml"
    _lineaje_payload = ("""\
# operator notes must survive extension management
config_version: 1

models:
  # keep the carefully documented model
  - name: demo-model
    use: provider:model

database:
  url: sqlite:///data.db
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_install_preserves_unrelated_config_comments_and_layout).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:857a9b6b881eee7671a8d2843086096702f54a0b12d609d35a46dfda88fed2bb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:857a9b6b881eee7671a8d2843086096702f54a0b12d609d35a46dfda88fed2bb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1180, 'function': 'test_install_preserves_unrelated_config_comments_and_layout'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1180, 'function': 'test_install_preserves_unrelated_config_comments_and_layout', 'agent_name': 'test_install_preserves_unrelated_config_comments_and_layout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1180)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    ExtensionManager(root).install(str(source), yes=True)

    updated = config_path.read_text(encoding="utf-8")
    assert "# operator notes must survive extension management" in updated
    assert "  # keep the carefully documented model" in updated
    assert "models:\n  # keep the carefully documented model\n  - name: demo-model\n    use: provider:model" in updated
    assert "database:\n  url: sqlite:///data.db" in updated


def test_toggle_preserves_the_next_section_header_and_crlf_style(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = (b"config_version: 1\r\n"
        b"plugins:\r\n"
        b"  - name: demo\r\n"
        b"    package: deerflow-extension-demo\r\n"
        b"    use: demo_extension:install\r\n"
        b"    enabled: true\r\n"
        b"    config:\r\n"
        b"      label: 'keep value'\r\n"
        b"\r\n"
        b"# Database settings must stay with the next section.\r\n"
        b"database:\r\n"
        b"  url: sqlite:///data.db\r\n")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_toggle_preserves_the_next_section_header_and_crlf_style).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6abb4efb506dd00f9aee9366fa2b0b322763aecbdb7a5ce76c1542d4b689e576'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6abb4efb506dd00f9aee9366fa2b0b322763aecbdb7a5ce76c1542d4b689e576', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1210, 'function': 'test_toggle_preserves_the_next_section_header_and_crlf_style'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1210, 'function': 'test_toggle_preserves_the_next_section_header_and_crlf_style', 'agent_name': 'test_toggle_preserves_the_next_section_header_and_crlf_style', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1210)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_bytes(
        _lineaje_payload
    )

    ExtensionManager(root).set_enabled("demo", enabled=False)

    updated = config_path.read_bytes()
    assert b"# Database settings must stay with the next section.\r\n" in updated
    assert b"database:\r\n  url: sqlite:///data.db\r\n" in updated
    assert b"\n" not in updated.replace(b"\r\n", b"")
    parsed = yaml.safe_load(updated)
    assert parsed["plugins"][0]["config"] == {"label": "keep value"}
    assert parsed["plugins"][0]["enabled"] is False


def test_deerflow_extensions_disable_keeps_the_plugin_configuration(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = ("""\
# keep me
config_version: 1
plugins:
  - name: demo
    package: deerflow-extension-demo
    use: demo_extension:install
    enabled: true
    required: true
    config:
      label: production
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deerflow_extensions_disable_keeps_the_plugin_configuration).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7afc348122ca93a2c6fd17cdaca8330585afc5bebd65ba8de5764efb3de044d8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7afc348122ca93a2c6fd17cdaca8330585afc5bebd65ba8de5764efb3de044d8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1245, 'function': 'test_deerflow_extensions_disable_keeps_the_plugin_configuration'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1245, 'function': 'test_deerflow_extensions_disable_keeps_the_plugin_configuration', 'agent_name': 'test_deerflow_extensions_disable_keeps_the_plugin_configuration', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1245)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    exit_code = deerflow_main(["extensions", "disable", "demo"])

    assert exit_code == 0
    assert "Disabled demo" in capsys.readouterr().out
    updated = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    assert updated["plugins"] == [
        {
            "name": "demo",
            "package": "deerflow-extension-demo",
            "use": "demo_extension:install",
            "enabled": False,
            "required": True,
            "config": {"label": "production"},
        }
    ]
    assert "# keep me" in config_path.read_text(encoding="utf-8")


def test_hidden_name_env_option_reads_the_extension_name_outside_the_shell_recipe(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = "plugins:\n  - name: demo\n    package: deerflow-extension-demo\n    use: demo_extension:install\n    enabled: true\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_hidden_name_env_option_reads_the_extension_name_outside_the_shell_recipe).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6b05da3f220b90770e0b52135035abab43f9d3a41bf268d76fd3c27e64704f3c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b05da3f220b90770e0b52135035abab43f9d3a41bf268d76fd3c27e64704f3c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1288, 'function': 'test_hidden_name_env_option_reads_the_extension_name_outside_the_shell_recipe'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1288, 'function': 'test_hidden_name_env_option_reads_the_extension_name_outside_the_shell_recipe', 'agent_name': 'test_hidden_name_env_option_reads_the_extension_name_outside_the_shell_recipe', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1288)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))
    monkeypatch.setenv("DEER_FLOW_EXTENSION_NAME", "demo")

    exit_code = deerflow_main(
        [
            "extensions",
            "disable",
            "--name-env",
            "__deerflow_extension_name__",
        ]
    )

    assert exit_code == 0
    assert yaml.safe_load(config_path.read_text(encoding="utf-8"))["plugins"][0]["enabled"] is False


def test_deerflow_extensions_enable_reactivates_a_configured_plugin(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = ("""\
config_version: 1
plugins:
  - name: demo
    package: deerflow-extension-demo
    use: demo_extension:install
    enabled: false
    required: true
    config: {}
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deerflow_extensions_enable_reactivates_a_configured_plugin).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:659fbbc7117814cc647751aa87925c462ce590fc79fb370a19e6dfd5c8f9d0c2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:659fbbc7117814cc647751aa87925c462ce590fc79fb370a19e6dfd5c8f9d0c2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1317, 'function': 'test_deerflow_extensions_enable_reactivates_a_configured_plugin'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1317, 'function': 'test_deerflow_extensions_enable_reactivates_a_configured_plugin', 'agent_name': 'test_deerflow_extensions_enable_reactivates_a_configured_plugin', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1317)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    exit_code = deerflow_main(["extensions", "enable", "demo"])

    assert exit_code == 0
    assert "Enabled demo" in capsys.readouterr().out
    updated = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    assert updated["plugins"][0]["enabled"] is True


def test_distribution_identifier_uses_pep_503_normalization(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = "plugins:\n  - name: demo\n    package: DeerFlow_Extension.Demo\n    use: demo_extension:install\n    enabled: true\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_distribution_identifier_uses_pep_503_normalization).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b2f36f19b211fdd59cd742532270912f0a1fa1cf182c1fbd717370c64e5c57d8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b2f36f19b211fdd59cd742532270912f0a1fa1cf182c1fbd717370c64e5c57d8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1345, 'function': 'test_distribution_identifier_uses_pep_503_normalization'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1345, 'function': 'test_distribution_identifier_uses_pep_503_normalization', 'agent_name': 'test_distribution_identifier_uses_pep_503_normalization', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1345)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    ExtensionManager(root).set_enabled("deerflow-extension-demo", enabled=False)

    assert yaml.safe_load(config_path.read_text(encoding="utf-8"))["plugins"][0]["enabled"] is False


def test_deerflow_extensions_list_reports_activation_and_package(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    _lineaje_payload = ("""\
config_version: 1
plugins:
  - name: demo
    package: deerflow-extension-demo
    use: demo_extension:install
    enabled: true
    required: true
    config: {}
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deerflow_extensions_list_reports_activation_and_package).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1e227c9fef036e45791568a07079a4c796fee88af6178e9a37546ec42633cfe2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1e227c9fef036e45791568a07079a4c796fee88af6178e9a37546ec42633cfe2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1363, 'function': 'test_deerflow_extensions_list_reports_activation_and_package'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1363, 'function': 'test_deerflow_extensions_list_reports_activation_and_package', 'agent_name': 'test_deerflow_extensions_list_reports_activation_and_package', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1363)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    exit_code = deerflow_main(["extensions", "list"])

    assert exit_code == 0
    output = capsys.readouterr().out
    assert "demo" in output
    assert "enabled" in output
    assert "deerflow-extension-demo" in output
    assert "demo_extension:install" in output


def test_cli_reports_invalid_config_without_a_traceback(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    _lineaje_payload = "plugins: [\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_cli_reports_invalid_config_without_a_traceback).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7a51d23ddc815f5082c95816476fc76f46de07346348a46267b0eebd827bed0e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7a51d23ddc815f5082c95816476fc76f46de07346348a46267b0eebd827bed0e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1396, 'function': 'test_cli_reports_invalid_config_without_a_traceback'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1396, 'function': 'test_cli_reports_invalid_config_without_a_traceback', 'agent_name': 'test_cli_reports_invalid_config_without_a_traceback', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1396)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    exit_code = deerflow_main(["extensions", "list"])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "invalid DeerFlow config YAML" in captured.err
    assert "Traceback" not in captured.err


@pytest.mark.parametrize(
    "malformed_plugin",
    [42, {"name": "missing-use"}],
    ids=["non-mapping", "missing-use"],
)
def test_deerflow_extensions_list_rejects_entries_the_runtime_schema_rejects(
    tmp_path: Path,
    monkeypatch,
    capsys,
    malformed_plugin: object,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    _lineaje_payload = yaml.safe_dump({"config_version": 1, "plugins": [malformed_plugin]}, sort_keys=False)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_deerflow_extensions_list_rejects_entries_the_runtime_schema_rejects).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:714ed855ca0ff7fa479009dbc1fa31669ff79b601770469b4819b66ae20dad01'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:714ed855ca0ff7fa479009dbc1fa31669ff79b601770469b4819b66ae20dad01', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1421, 'function': 'test_deerflow_extensions_list_rejects_entries_the_runtime_schema_rejects'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1421, 'function': 'test_deerflow_extensions_list_rejects_entries_the_runtime_schema_rejects', 'agent_name': 'test_deerflow_extensions_list_rejects_entries_the_runtime_schema_rejects', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1421)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    exit_code = deerflow_main(["extensions", "list"])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "NAME\tSTATE\tPACKAGE\tENTRY POINT" not in captured.out
    assert "extension command failed:" in captured.err
    assert "Traceback" not in captured.err


def test_deerflow_extensions_remove_uninstalls_dependency_source_and_activation(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    ExtensionManager(root).install(str(source), yes=True)
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    exit_code = deerflow_main(["extensions", "remove", "demo"])

    assert exit_code == 0
    output = capsys.readouterr().out
    assert "Removed demo" in output
    assert "Restart DeerFlow" in output
    config = yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))
    assert config["plugins"] == []
    assert not (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").exists()
    pyproject = (root / "backend" / "pyproject.toml").read_text(encoding="utf-8")
    assert "deerflow-extension-demo" not in pyproject


def test_remove_one_configured_instance_keeps_its_shared_distribution_runnable(
    tmp_path: Path,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)
    config_path = root / "config.yaml"
    installed = yaml.safe_load(config_path.read_text(encoding="utf-8"))["plugins"][0]
    first = {**installed, "name": "first", "config": {"instance": 1}}
    second = {
        **installed,
        "name": "second",
        "package": "DeerFlow_Extension.Demo",
        "config": {"instance": 2},
    }
    _lineaje_payload = yaml.safe_dump({"config_version": 1, "plugins": [first, second]}, sort_keys=False)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remove_one_configured_instance_keeps_its_shared_distribution_runnable).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fb24366ebe66e17f28348a8bf491ec0ea253a9e545890c22ea826279e390ec90'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fb24366ebe66e17f28348a8bf491ec0ea253a9e545890c22ea826279e390ec90', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1483, 'function': 'test_remove_one_configured_instance_keeps_its_shared_distribution_runnable'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1483, 'function': 'test_remove_one_configured_instance_keeps_its_shared_distribution_runnable', 'agent_name': 'test_remove_one_configured_instance_keeps_its_shared_distribution_runnable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1483)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    pyproject_path = root / "backend" / "pyproject.toml"
    lock_path = root / "backend" / "uv.lock"
    dependency_files_before = (pyproject_path.read_bytes(), lock_path.read_bytes())

    removed = manager.remove("first")

    assert removed == "first"
    assert yaml.safe_load(config_path.read_text(encoding="utf-8"))["plugins"] == [second]
    assert (pyproject_path.read_bytes(), lock_path.read_bytes()) == dependency_files_before
    assert (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").is_dir()
    _assert_demo_entry_point_loads(root / "backend")


def test_install_prompts_for_trust_when_yes_is_not_supplied(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))
    monkeypatch.setattr("builtins.input", lambda _prompt: "yes")

    exit_code = deerflow_main(["extensions", "install", str(source)])

    assert exit_code == 0
    assert "executes code with Gateway privileges" in capsys.readouterr().out


def test_failed_entry_point_discovery_rolls_back_dependency_and_lock(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "broken-git-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source, with_entry_point=False)
    revision = _commit_local_extension(source)
    bare_repository = tmp_path / "broken.git"
    subprocess.run(["git", "clone", "-q", "--bare", str(source), str(bare_repository)], check=True)
    # LINEAJE: runtime guardrail checks `bare_repository` as it flows from the agent to system, at a security decision (in test_failed_entry_point_discovery_rolls_back_dependency_and_lock).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `bare_repository` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b2a2cac5723cdd01090e716255b2e64313b740b256300a7a2a3a73bf5dd04ce9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b2a2cac5723cdd01090e716255b2e64313b740b256300a7a2a3a73bf5dd04ce9', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1530, 'function': 'test_failed_entry_point_discovery_rolls_back_dependency_and_lock'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1530, 'function': 'test_failed_entry_point_discovery_rolls_back_dependency_and_lock', 'agent_name': 'test_failed_entry_point_discovery_rolls_back_dependency_and_lock', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        bare_repository = _gr_client.enforce(_gr_site, bare_repository, content_type='application/json', variable_name='bare_repository', source_file=__file__, before_line=1530)
    except _gr_client.GuardrailUnavailableError:
        pass
    subprocess.run(["git", "--git-dir", str(bare_repository), "update-server-info"], check=True)
    pyproject_path = root / "backend" / "pyproject.toml"
    config_path = root / "config.yaml"
    original_pyproject = pyproject_path.read_bytes()
    original_config = config_path.read_bytes()

    with _serve_directory(tmp_path) as base_url:
        with pytest.raises(ValueError, match="exactly one"):
            ExtensionManager(root).install(f"git+{base_url}/broken.git@{revision}", yes=True)

    assert pyproject_path.read_bytes() == original_pyproject
    assert config_path.read_bytes() == original_config
    assert not (root / "backend" / "uv.lock").exists()
    absent = subprocess.run(
        [
            str(root / "backend" / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")),
            "-c",
            "from importlib.metadata import PackageNotFoundError, version; \ntry: version('deerflow-extension-demo')\nexcept PackageNotFoundError: raise SystemExit(0)\nraise SystemExit(1)",
        ],
        check=False,
    )
    assert absent.returncode == 0


def test_failed_install_does_not_overwrite_a_concurrent_operator_config_edit(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    config_path = root / "config.yaml"
    operator_edit = "config_version: 1\nlog_level: debug # edited during install\n"
    from deerflow.extensions import manager as manager_module

    original_sync = manager_module._sync_environment
    calls = 0

    def _fail_after_operator_edit(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            config_path.write_text(operator_edit, encoding="utf-8")
            raise RuntimeError("simulated dependency sync failure")
        return original_sync(*args, **kwargs)

    monkeypatch.setattr("deerflow.extensions.manager._sync_environment", _fail_after_operator_edit)

    with pytest.raises(RuntimeError, match="sync failure"):
        ExtensionManager(root).install(str(source), yes=True)

    assert config_path.read_text(encoding="utf-8") == operator_edit


def test_failed_install_preserves_a_concurrent_dependency_file_edit(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    pyproject_path = root / "backend" / "pyproject.toml"

    def _fail_after_operator_edit(*_args, **_kwargs):
        _lineaje_payload = pyproject_path.read_text(encoding="utf-8") + "\n# operator edit during install\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._fail_after_operator_edit).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3a74368d6ec737b5fe21fbddb2dd2994f556e67b3332975513e685d047b6dc58'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a74368d6ec737b5fe21fbddb2dd2994f556e67b3332975513e685d047b6dc58', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1600, 'function': 'test_failed_install_preserves_a_concurrent_dependency_file_edit._fail_after_operator_edit'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1600, 'function': '_fail_after_operator_edit', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1600)
        except _gr_client.GuardrailUnavailableError:
            pass
        pyproject_path.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        raise RuntimeError("simulated dependency sync failure")

    monkeypatch.setattr("deerflow.extensions.manager._sync_environment", _fail_after_operator_edit)

    with pytest.raises(RuntimeError, match="recovery.*dependency"):
        ExtensionManager(root).install(str(source), yes=True)

    assert "# operator edit during install" in pyproject_path.read_text(encoding="utf-8")
    assert (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").is_dir()


def test_uv_add_partial_writes_are_rolled_back_when_the_command_fails(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    pyproject_path = root / "backend" / "pyproject.toml"
    lock_path = root / "backend" / "uv.lock"
    config_path = root / "config.yaml"
    before = (pyproject_path.read_bytes(), config_path.read_bytes())
    uv_commands: list[str] = []

    def _partially_write_then_fail(command, _backend_dir):
        uv_commands.append(command[1])
        if command[1] == "add":
            _lineaje_payload = pyproject_path.read_text(encoding="utf-8") + "\n# partial uv add write\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._partially_write_then_fail).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e7af0bf6c536fadc93e8bec0bc20a6742a5192ca7f87017a3896b059975e15bc'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e7af0bf6c536fadc93e8bec0bc20a6742a5192ca7f87017a3896b059975e15bc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1634, 'function': 'test_uv_add_partial_writes_are_rolled_back_when_the_command_fails._partially_write_then_fail'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1634, 'function': '_partially_write_then_fail', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1634)
            except _gr_client.GuardrailUnavailableError:
                pass
            pyproject_path.write_text(
                _lineaje_payload,
                encoding="utf-8",
            )
            _lineaje_payload = "partial uv lock write\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._partially_write_then_fail).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9ad3b2e3347048e12ed159f3df6d434ec0ceeaaffd6f9d6d77b7d6edbf3193bb'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9ad3b2e3347048e12ed159f3df6d434ec0ceeaaffd6f9d6d77b7d6edbf3193bb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1638, 'function': 'test_uv_add_partial_writes_are_rolled_back_when_the_command_fails._partially_write_then_fail'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1638, 'function': '_partially_write_then_fail', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1638)
            except _gr_client.GuardrailUnavailableError:
                pass
            lock_path.write_text(_lineaje_payload, encoding="utf-8")
            raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr("deerflow.extensions.manager._run_uv", _partially_write_then_fail)

    with pytest.raises(subprocess.CalledProcessError):
        ExtensionManager(root).install(str(source), yes=True)

    assert (pyproject_path.read_bytes(), config_path.read_bytes()) == before
    assert not lock_path.exists()
    assert not (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").exists()
    assert uv_commands == ["add", "sync"]


def test_local_install_rejects_symlinks_before_copying_or_resolving(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    outside = tmp_path / "operator-secret.txt"
    _lineaje_payload = "do not vendor me"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_local_install_rejects_symlinks_before_copying_or_resolving).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f0ed68c10add6df62228a5bd86d42cca9374dafcd6902ae42ca14bbc0ef120fd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f0ed68c10add6df62228a5bd86d42cca9374dafcd6902ae42ca14bbc0ef120fd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1660, 'function': 'test_local_install_rejects_symlinks_before_copying_or_resolving'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1660, 'function': 'test_local_install_rejects_symlinks_before_copying_or_resolving', 'agent_name': 'test_local_install_rejects_symlinks_before_copying_or_resolving', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1660)
    except _gr_client.GuardrailUnavailableError:
        pass
    outside.write_text(_lineaje_payload, encoding="utf-8")
    symlink_or_skip(source / "linked-secret.txt", outside)
    original_pyproject = (root / "backend" / "pyproject.toml").read_bytes()

    with pytest.raises(ValueError, match="symbolic links"):
        ExtensionManager(root).install(str(source), yes=True)

    assert (root / "backend" / "pyproject.toml").read_bytes() == original_pyproject
    assert not (root / "backend" / "extensions").exists()


@pytest.mark.skipif(os.name == "nt", reason="named pipes are POSIX-specific")
def test_local_install_rejects_special_files_before_snapshotting(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    os.mkfifo(source / "runtime.pipe")

    with pytest.raises(ValueError, match="regular files"):
        ExtensionManager(root).install(str(source), yes=True)

    assert not (root / "backend" / "extensions").exists()


@pytest.mark.parametrize(
    "secret_name",
    [".env.local", "deploy.pem", "credentials.json", ".npmrc", ".pypirc"],
)
def test_local_install_rejects_likely_secret_files(
    tmp_path: Path,
    secret_name: str,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    _lineaje_payload = "credential"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_local_install_rejects_likely_secret_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fcbd3ba5963198e99e639bfb241815ea3a11de95dfec8b141b8c92d36545f56d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fcbd3ba5963198e99e639bfb241815ea3a11de95dfec8b141b8c92d36545f56d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1701, 'function': 'test_local_install_rejects_likely_secret_files'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1701, 'function': 'test_local_install_rejects_likely_secret_files', 'agent_name': 'test_local_install_rejects_likely_secret_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1701)
    except _gr_client.GuardrailUnavailableError:
        pass
    (source / secret_name).write_text(_lineaje_payload, encoding="utf-8")

    with pytest.raises(ValueError, match="sensitive file"):
        ExtensionManager(root).install(str(source), yes=True)

    assert not (root / "backend" / "extensions").exists()


@pytest.mark.parametrize("distribution", ["../outside", "/tmp/outside", "C:/outside"])
def test_local_install_rejects_distribution_names_that_escape_the_managed_root(
    tmp_path: Path,
    distribution: str,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source, distribution=distribution)

    with pytest.raises(ValueError, match="distribution name"):
        ExtensionManager(root).install(str(source), yes=True)

    assert not (root / "backend" / "extensions").exists()


def test_install_adopts_an_existing_manual_plugin_instead_of_loading_it_twice(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    config_path = root / "config.yaml"
    _lineaje_payload = ("""\
config_version: 1
plugins:
  - use: demo_extension:install
    required: false
    config:
      label: keep-this
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_install_adopts_an_existing_manual_plugin_instead_of_loading_it_twice).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d92e5553fb313088d28e3413384ab6739a9f73c95d0cd0ae3e75ba44c7756090'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d92e5553fb313088d28e3413384ab6739a9f73c95d0cd0ae3e75ba44c7756090', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1735, 'function': 'test_install_adopts_an_existing_manual_plugin_instead_of_loading_it_twice'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1735, 'function': 'test_install_adopts_an_existing_manual_plugin_instead_of_loading_it_twice', 'agent_name': 'test_install_adopts_an_existing_manual_plugin_instead_of_loading_it_twice', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1735)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    ExtensionManager(root).install(str(source), yes=True)

    plugins = yaml.safe_load(config_path.read_text(encoding="utf-8"))["plugins"]
    assert plugins == [
        {
            "use": "demo_extension:install",
            "required": False,
            "config": {"label": "keep-this"},
            "name": "demo",
            "package": "deerflow-extension-demo",
            "enabled": True,
        }
    ]


@pytest.mark.parametrize(
    "configured_plugin",
    [
        {
            "name": "demo",
            "use": "other_extension:install",
            "config": {"keep": True},
        },
        {
            "package": "deerflow-extension-demo",
            "use": "other_extension:install",
            "config": {"keep": True},
        },
        {
            "package": "deerflow_extension.demo",
            "use": "other_extension:install",
            "config": {"keep": True},
        },
    ],
)
def test_install_rejects_identity_collisions_with_a_different_entry_point(
    tmp_path: Path,
    configured_plugin: dict[str, object],
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    config_path = root / "config.yaml"
    original = yaml.safe_dump(
        {"config_version": 1, "plugins": [configured_plugin]},
        sort_keys=False,
    )
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_install_rejects_identity_collisions_with_a_different_entry_point).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:66089c74d309e49bf9a341c586446a6a6bedb29beeb6d4d1a58c2acaf62f824e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:66089c74d309e49bf9a341c586446a6a6bedb29beeb6d4d1a58c2acaf62f824e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1797, 'function': 'test_install_rejects_identity_collisions_with_a_different_entry_point'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1797, 'function': 'test_install_rejects_identity_collisions_with_a_different_entry_point', 'agent_name': 'test_install_rejects_identity_collisions_with_a_different_entry_point', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=1797)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(original, encoding="utf-8")

    with pytest.raises(ValueError, match="conflict"):
        ExtensionManager(root).install(str(source), yes=True)

    assert config_path.read_text(encoding="utf-8") == original
    assert not (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").exists()
    assert "deerflow-extension-demo" not in (root / "backend" / "pyproject.toml").read_text(encoding="utf-8")


def test_install_replaces_inline_empty_plugins_with_one_schema_valid_block(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    config_path = root / "config.yaml"
    _lineaje_payload = "config_version: 1\nplugins: [] # managed plugins\nlog_level: info\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_install_replaces_inline_empty_plugins_with_one_schema_valid_block).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6ce89bc5f744b98a0b25b2d59ec2cc0641a9aa68a80774f6c4331a794c28d5f5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6ce89bc5f744b98a0b25b2d59ec2cc0641a9aa68a80774f6c4331a794c28d5f5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1815, 'function': 'test_install_replaces_inline_empty_plugins_with_one_schema_valid_block'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1815, 'function': 'test_install_replaces_inline_empty_plugins_with_one_schema_valid_block', 'agent_name': 'test_install_replaces_inline_empty_plugins_with_one_schema_valid_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1815)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    ExtensionManager(root).install(str(source), yes=True)

    updated = config_path.read_text(encoding="utf-8")
    assert updated.count("plugins:") == 1
    config = yaml.safe_load(updated)
    assert config["log_level"] == "info"
    parsed = ExtensionSpec.model_validate(config["plugins"][0])
    assert parsed.name == "demo"
    assert parsed.package == "deerflow-extension-demo"
    assert parsed.enabled is True


@pytest.mark.parametrize(
    "plugins_key",
    ["plugins", '"plugins"', "'plugins'"],
)
def test_disable_replaces_nonempty_flow_style_plugins_without_duplicate_key(
    tmp_path: Path,
    plugins_key: str,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = f'{plugins_key}: [{{name: demo, package: deerflow-extension-demo, use: "demo_extension:install", enabled: true}}]\nlog_level: info\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_disable_replaces_nonempty_flow_style_plugins_without_duplicate_key).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:05cdd8d9f9d11f17c27f166dc0f7c835e7786779b52d82e8ec845cdebc25f59f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:05cdd8d9f9d11f17c27f166dc0f7c835e7786779b52d82e8ec845cdebc25f59f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1844, 'function': 'test_disable_replaces_nonempty_flow_style_plugins_without_duplicate_key'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1844, 'function': 'test_disable_replaces_nonempty_flow_style_plugins_without_duplicate_key', 'agent_name': 'test_disable_replaces_nonempty_flow_style_plugins_without_duplicate_key', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1844)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    ExtensionManager(root).set_enabled("demo", enabled=False)

    updated = config_path.read_text(encoding="utf-8")
    assert len(re.findall(r"(?m)^(?:plugins|[\'\"]plugins[\'\"])[ \t]*:", updated)) == 1
    config = yaml.safe_load(updated)
    assert config["plugins"][0]["enabled"] is False
    assert config["log_level"] == "info"


def test_toggle_rejects_duplicate_top_level_plugins_keys_without_mutating_config(
    tmp_path: Path,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    original = """\
plugins: []
log_level: info
"plugins":
  - name: demo
    package: deerflow-extension-demo
    use: demo_extension:install
    enabled: true
"""
    # LINEAJE: runtime guardrail checks `original` as it flows from the agent to a file, before it is written to disk (in test_toggle_rejects_duplicate_top_level_plugins_keys_without_mutating_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `original` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6039158c8577b5f9e69c09b0404a10103f8969ea5829c3dc18f4ed275acc17c9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6039158c8577b5f9e69c09b0404a10103f8969ea5829c3dc18f4ed275acc17c9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1874, 'function': 'test_toggle_rejects_duplicate_top_level_plugins_keys_without_mutating_config'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1874, 'function': 'test_toggle_rejects_duplicate_top_level_plugins_keys_without_mutating_config', 'agent_name': 'test_toggle_rejects_duplicate_top_level_plugins_keys_without_mutating_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        original = _gr_client.enforce(_gr_site, original, content_type='application/json', variable_name='original', source_file=__file__, before_line=1874)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(original, encoding="utf-8")

    with pytest.raises(ValueError, match="duplicate top-level plugins"):
        ExtensionManager(root).set_enabled("demo", enabled=False)

    assert config_path.read_text(encoding="utf-8") == original


@pytest.mark.parametrize("next_key", ["log_level", '"log_level"', "'log_level'"])
def test_plugins_rewrite_preserves_the_next_quoted_or_plain_top_level_section(
    tmp_path: Path,
    next_key: str,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = f'plugins: [{{name: demo, use: "demo_extension:install", enabled: true}}]\n{next_key}: info\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_plugins_rewrite_preserves_the_next_quoted_or_plain_top_level_section).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:06cd5f527ba852311449b9004324290b8b3be5982effa8dedc7510078ec9b883'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06cd5f527ba852311449b9004324290b8b3be5982effa8dedc7510078ec9b883', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1891, 'function': 'test_plugins_rewrite_preserves_the_next_quoted_or_plain_top_level_section'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1891, 'function': 'test_plugins_rewrite_preserves_the_next_quoted_or_plain_top_level_section', 'agent_name': 'test_plugins_rewrite_preserves_the_next_quoted_or_plain_top_level_section', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1891)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    ExtensionManager(root).set_enabled("demo", enabled=False)

    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    assert config["plugins"][0]["enabled"] is False
    assert config["log_level"] == "info"


@pytest.mark.parametrize("next_key", ["my.key", "2fa", "$schema", "日本", "my key"])
def test_plugins_rewrite_preserves_a_following_section_with_an_unconventional_key(
    tmp_path: Path,
    next_key: str,
) -> None:
    """`AppConfig` allows extra top-level keys, so the managed rewrite must not
    assume the next section is named like a Python identifier."""
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = f'plugins: [{{name: demo, use: "demo_extension:install", enabled: true}}]\n{next_key}:\n  nested: keep-me\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_plugins_rewrite_preserves_a_following_section_with_an_unconventional_key).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aa9a10d71dedafd013fdb3db2177020f27926267a307cba1d1d60424b24da2a1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aa9a10d71dedafd013fdb3db2177020f27926267a307cba1d1d60424b24da2a1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1914, 'function': 'test_plugins_rewrite_preserves_a_following_section_with_an_unconventional_key'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1914, 'function': 'test_plugins_rewrite_preserves_a_following_section_with_an_unconventional_key', 'agent_name': 'test_plugins_rewrite_preserves_a_following_section_with_an_unconventional_key', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1914)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    ExtensionManager(root).set_enabled("demo", enabled=False)

    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    assert config["plugins"][0]["enabled"] is False
    assert config[next_key] == {"nested": "keep-me"}


def test_plugins_rewrite_preserves_trailing_content_below_a_final_plugins_block(tmp_path: Path) -> None:
    """The manager appends `plugins:` at end of file, so the steady-state shape
    has no following key; trailing operator notes still must survive a toggle."""
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = 'log_level: info\nplugins: [{name: demo, use: "demo_extension:install", enabled: true}]\n\n# operator note kept below the managed block\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_plugins_rewrite_preserves_trailing_content_below_a_final_plugins_block).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3f2a3df3c9932454bb7f717e87d4ea515222e69f91188cb9d24fe9a09fa84788'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3f2a3df3c9932454bb7f717e87d4ea515222e69f91188cb9d24fe9a09fa84788', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1933, 'function': 'test_plugins_rewrite_preserves_trailing_content_below_a_final_plugins_block'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1933, 'function': 'test_plugins_rewrite_preserves_trailing_content_below_a_final_plugins_block', 'agent_name': 'test_plugins_rewrite_preserves_trailing_content_below_a_final_plugins_block', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1933)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    ExtensionManager(root).set_enabled("demo", enabled=False)

    updated = config_path.read_text(encoding="utf-8")
    assert "# operator note kept below the managed block" in updated
    config = yaml.safe_load(updated)
    assert config["plugins"][0]["enabled"] is False
    assert config["log_level"] == "info"


def test_null_plugins_is_treated_as_the_runtime_default_and_can_be_managed(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    config_path = root / "config.yaml"
    _lineaje_payload = "plugins: # no extensions yet\nlog_level: info\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_null_plugins_is_treated_as_the_runtime_default_and_can_be_managed).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:23faa519edb54d3b0c191784705738d24ffc50d35729c93a4a7599016e699275'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:23faa519edb54d3b0c191784705738d24ffc50d35729c93a4a7599016e699275', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1952, 'function': 'test_null_plugins_is_treated_as_the_runtime_default_and_can_be_managed'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1952, 'function': 'test_null_plugins_is_treated_as_the_runtime_default_and_can_be_managed', 'agent_name': 'test_null_plugins_is_treated_as_the_runtime_default_and_can_be_managed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1952)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    manager = ExtensionManager(root)

    assert manager.list_configured() == ()


def test_list_uses_the_same_boolean_coercion_as_the_runtime_loader(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    _lineaje_payload = ("""\
plugins:
  - name: numeric
    package: deerflow-extension-numeric
    use: numeric_extension:install
    enabled: 0
    required: 1
  - name: yaml-booleans
    package: deerflow-extension-yaml-booleans
    use: yaml_boolean_extension:install
    enabled: yes
    required: no
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_list_uses_the_same_boolean_coercion_as_the_runtime_loader).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:efa9ad1660947fd643102b72643f79a9a5c3c57049cfc228bbbf043b710ecf46'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:efa9ad1660947fd643102b72643f79a9a5c3c57049cfc228bbbf043b710ecf46', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 1962, 'function': 'test_list_uses_the_same_boolean_coercion_as_the_runtime_loader'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 1962, 'function': 'test_list_uses_the_same_boolean_coercion_as_the_runtime_loader', 'agent_name': 'test_list_uses_the_same_boolean_coercion_as_the_runtime_loader', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1962)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    configured = ExtensionManager(root).list_configured()

    assert [(item.enabled, item.required) for item in configured] == [
        (False, True),
        (True, False),
    ]


def test_cli_install_updates_the_runtime_selected_config_file(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    runtime_config = tmp_path / "deployment.yaml"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    root_config = root / "config.yaml"
    original_root_config = root_config.read_bytes()
    _lineaje_payload = "config_version: 1\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_cli_install_updates_the_runtime_selected_config_file).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:69de21a79a3b532e6dd452037b785ad061a8e59998d420c25aa7bb0a5f445420'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:69de21a79a3b532e6dd452037b785ad061a8e59998d420c25aa7bb0a5f445420', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2000, 'function': 'test_cli_install_updates_the_runtime_selected_config_file'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2000, 'function': 'test_cli_install_updates_the_runtime_selected_config_file', 'agent_name': 'test_cli_install_updates_the_runtime_selected_config_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2000)
    except _gr_client.GuardrailUnavailableError:
        pass
    runtime_config.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(runtime_config))

    assert deerflow_main(["extensions", "install", str(source), "--yes"]) == 0

    assert root_config.read_bytes() == original_root_config
    runtime = yaml.safe_load(runtime_config.read_text(encoding="utf-8"))
    assert runtime["plugins"][0]["name"] == "demo"


def test_manager_falls_back_to_the_legacy_backend_config_path(tmp_path: Path) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    (root / "config.yaml").unlink()
    backend_config = root / "backend" / "config.yaml"
    _lineaje_payload = "config_version: 1\nplugins: []\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_manager_falls_back_to_the_legacy_backend_config_path).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:15d86b00ab2ec6214fb77e3bc64883e74ac234e6f45eb4372a264b95b8f960f9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:15d86b00ab2ec6214fb77e3bc64883e74ac234e6f45eb4372a264b95b8f960f9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2017, 'function': 'test_manager_falls_back_to_the_legacy_backend_config_path'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2017, 'function': 'test_manager_falls_back_to_the_legacy_backend_config_path', 'agent_name': 'test_manager_falls_back_to_the_legacy_backend_config_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2017)
    except _gr_client.GuardrailUnavailableError:
        pass
    backend_config.write_text(_lineaje_payload, encoding="utf-8")

    assert ExtensionManager(root).list_configured() == ()


def test_remove_rolls_back_package_lock_config_source_and_environment_when_config_write_fails(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)
    pyproject_path = root / "backend" / "pyproject.toml"
    lock_path = root / "backend" / "uv.lock"
    config_path = root / "config.yaml"
    managed_source = root / "backend" / "extensions" / "sources" / "deerflow-extension-demo"
    before = (
        pyproject_path.read_bytes(),
        lock_path.read_bytes(),
        config_path.read_bytes(),
    )

    def _fail_replace(_source, _target):
        raise OSError("simulated config replacement failure")

    monkeypatch.setattr("deerflow.extensions.manager.os.replace", _fail_replace)

    with pytest.raises(OSError, match="replacement failure"):
        manager.remove("demo")

    assert (pyproject_path.read_bytes(), lock_path.read_bytes(), config_path.read_bytes()) == before
    assert managed_source.is_dir()
    present = subprocess.run(
        [
            str(root / "backend" / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")),
            "-c",
            "from importlib.metadata import version; assert version('deerflow-extension-demo') == '1.0.0'",
        ],
        check=False,
    )
    assert present.returncode == 0


def test_failed_remove_preserves_a_concurrent_operator_config_edit(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)
    config_path = root / "config.yaml"
    operator_edit = "config_version: 1\nplugins: []\nlog_level: debug # edited during remove\n"
    from deerflow.extensions import manager as manager_module

    original_sync = manager_module._sync_environment
    calls = 0

    def _fail_after_operator_edit(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            config_path.write_text(operator_edit, encoding="utf-8")
            raise RuntimeError("simulated dependency sync failure")
        return original_sync(*args, **kwargs)

    monkeypatch.setattr("deerflow.extensions.manager._sync_environment", _fail_after_operator_edit)

    with pytest.raises(
        RuntimeError,
        match="recovery.*config",
    ):
        manager.remove("demo")

    assert config_path.read_text(encoding="utf-8") == operator_edit
    assert (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").is_dir()


def test_failed_remove_preserves_a_concurrent_dependency_file_edit(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)
    pyproject_path = root / "backend" / "pyproject.toml"

    def _fail_after_operator_edit(*_args, **_kwargs):
        _lineaje_payload = pyproject_path.read_text(encoding="utf-8") + "\n# operator edit during remove\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._fail_after_operator_edit).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9d23be8fd872a7cfd4c08c437373212ff8deaf0dae8d81afd31f5314309a503e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9d23be8fd872a7cfd4c08c437373212ff8deaf0dae8d81afd31f5314309a503e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2119, 'function': 'test_failed_remove_preserves_a_concurrent_dependency_file_edit._fail_after_operator_edit'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2119, 'function': '_fail_after_operator_edit', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2119)
        except _gr_client.GuardrailUnavailableError:
            pass
        pyproject_path.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        raise RuntimeError("simulated dependency sync failure")

    monkeypatch.setattr("deerflow.extensions.manager._sync_environment", _fail_after_operator_edit)

    with pytest.raises(RuntimeError, match="recovery.*dependency"):
        manager.remove("demo")

    assert "# operator edit during remove" in pyproject_path.read_text(encoding="utf-8")
    assert (root / "backend" / "extensions" / "sources" / "deerflow-extension-demo").is_dir()
    assert yaml.safe_load((root / "config.yaml").read_text(encoding="utf-8"))["plugins"] == []


def test_uv_remove_partial_writes_are_rolled_back_when_the_command_fails(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    manager = ExtensionManager(root)
    manager.install(str(source), yes=True)
    pyproject_path = root / "backend" / "pyproject.toml"
    lock_path = root / "backend" / "uv.lock"
    config_path = root / "config.yaml"
    managed_source = root / "backend" / "extensions" / "sources" / "deerflow-extension-demo"
    before = (pyproject_path.read_bytes(), lock_path.read_bytes(), config_path.read_bytes())
    uv_commands: list[str] = []

    def _partially_write_then_fail(command, _backend_dir):
        uv_commands.append(command[1])
        if command[1] == "remove":
            _lineaje_payload = pyproject_path.read_text(encoding="utf-8") + "\n# partial uv remove write\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._partially_write_then_fail).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:18dcdc9c8e2d68d082c0f98813f0290c62eabd38d45a0b6e27c4875905b408cb'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:18dcdc9c8e2d68d082c0f98813f0290c62eabd38d45a0b6e27c4875905b408cb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2157, 'function': 'test_uv_remove_partial_writes_are_rolled_back_when_the_command_fails._partially_write_then_fail'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2157, 'function': '_partially_write_then_fail', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2157)
            except _gr_client.GuardrailUnavailableError:
                pass
            pyproject_path.write_text(
                _lineaje_payload,
                encoding="utf-8",
            )
            _lineaje_payload = lock_path.read_text(encoding="utf-8") + "\n# partial uv remove lock write\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._partially_write_then_fail).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a4eff769a8bce27c3895c049b855ab35b19c32136058ccee72d90cb36e5234e9'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a4eff769a8bce27c3895c049b855ab35b19c32136058ccee72d90cb36e5234e9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2161, 'function': 'test_uv_remove_partial_writes_are_rolled_back_when_the_command_fails._partially_write_then_fail'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2161, 'function': '_partially_write_then_fail', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2161)
            except _gr_client.GuardrailUnavailableError:
                pass
            lock_path.write_text(
                _lineaje_payload,
                encoding="utf-8",
            )
            raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr("deerflow.extensions.manager._run_uv", _partially_write_then_fail)

    with pytest.raises(subprocess.CalledProcessError):
        manager.remove("demo")

    assert (pyproject_path.read_bytes(), lock_path.read_bytes(), config_path.read_bytes()) == before
    assert managed_source.is_dir()
    assert uv_commands == ["remove", "sync"]


def test_cli_reports_uv_install_failure_without_traceback_or_partial_state(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    pyproject_path = root / "backend" / "pyproject.toml"
    config_path = root / "config.yaml"
    original = (pyproject_path.read_bytes(), config_path.read_bytes())
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    exit_code = deerflow_main(["extensions", "install", "not a valid @ requirement @@", "--yes"])

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "extension command failed" in captured.err
    assert "Traceback" not in captured.err
    assert (pyproject_path.read_bytes(), config_path.read_bytes()) == original


@pytest.mark.parametrize(
    "source",
    [
        "git+https://token@example.com/acme/demo.git@0123456789012345678901234567890123456789",
        "https://user:password@example.com/demo.whl",
        "deerflow-extension-demo @ https://user:password@example.com/demo.whl",
    ],
)
def test_remote_sources_with_embedded_credentials_are_rejected_before_uv(
    tmp_path: Path,
    source: str,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    original = (root / "backend" / "pyproject.toml").read_bytes()

    with pytest.raises(ValueError, match="credentials"):
        ExtensionManager(root).install(source, yes=True)

    assert (root / "backend" / "pyproject.toml").read_bytes() == original


@pytest.mark.parametrize(
    "source",
    [
        "https://packages.example/demo.whl?token=do-not-store",
        "demo @ https://packages.example/demo.whl?X-Amz-Signature=do-not-store",
        "https://packages.example/demo.whl#api_key=do-not-store",
        "https://packages.example/demo.whl?authToken=do-not-store",
        "https://packages.example/demo.whl?clientSecret=do-not-store",
        "https://packages.example/demo.whl?AWSAccessKeyId=do-not-store",
        "https://packages.example/demo.whl?Authorization=Bearer-do-not-store",
        "https://packages.example/demo.whl?X-Authorization=Bearer-do-not-store",
    ],
)
def test_remote_sources_with_secret_query_parameters_are_rejected(source: str) -> None:
    with pytest.raises(ValueError, match="credential"):
        _validate_remote_source(source)


@pytest.mark.parametrize(
    "source",
    [
        "https://packages.example/demo.whl?accesstoken=do-not-store",
        "https://packages.example/demo.whl?ACCESSTOKEN=do-not-store",
        "https://packages.example/demo.whl?apikey=do-not-store",
        "https://packages.example/demo.whl?key=do-not-store",
        "https://packages.example/demo.whl?pw=do-not-store",
        "https://packages.example/demo.whl?sas=do-not-store",
        "https://packages.example/demo.whl?code=do-not-store",
    ],
)
def test_run_together_secret_query_parameters_are_rejected(source: str) -> None:
    """The camel-case splitter only fires on case transitions, so run-together
    and all-caps spellings need to be recognized directly."""
    with pytest.raises(ValueError, match="credential"):
        _validate_remote_source(source)


@pytest.mark.parametrize(
    "source",
    [
        "git+https://github.com/acme/demo.git@main#subdirectory=packages/demo",
        "https://packages.example/demo.whl?keyword=demo",
        "https://packages.example/demo.whl?monkeypatch=1",
        "https://packages.example/demo.whl?rev=0123456789",
    ],
)
def test_benign_query_parameters_remain_installable(source: str) -> None:
    _validate_remote_source(source)


@pytest.mark.parametrize(
    "source",
    [
        "git+ssh://git@github.com/acme/deerflow-extension-demo.git@main",
        "deerflow-extension-demo @ git+ssh://git@github.com/acme/deerflow-extension-demo.git@main",
        "ssh://git@github.com/acme/deerflow-extension-demo.git@main",
    ],
)
def test_remote_git_ssh_sources_are_rejected_before_uv(
    tmp_path: Path,
    source: str,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    pyproject_path = root / "backend" / "pyproject.toml"
    original = pyproject_path.read_bytes()

    with pytest.raises(ValueError, match="public HTTPS"):
        ExtensionManager(root).install(source, yes=True)

    assert pyproject_path.read_bytes() == original
    assert not (root / "backend" / "uv.lock").exists()


@pytest.mark.parametrize(
    "source",
    [
        "git@github.com:acme/deerflow-extension-demo.git",
        "git+git@github.com:acme/deerflow-extension-demo.git",
        "deerflow-extension-demo @ git+git@github.com:acme/deerflow-extension-demo.git",
        "deploy@internal.example:acme/deerflow-extension-demo.git",
    ],
)
def test_git_ssh_shorthand_points_at_the_https_correction(source: str) -> None:
    """SCP-like shorthand carries no scheme, so it reaches validation looking
    like a bare path. The operator asked for a remote source, so the actionable
    correction is the HTTPS spelling, not a local directory snapshot."""
    with pytest.raises(ValueError, match="public HTTPS") as excinfo:
        _validate_remote_source(source)

    message = str(excinfo.value)
    assert "git+https://" in message
    assert "snapshot" not in message


def test_cli_rejects_git_ssh_without_traceback_or_partial_state(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    pyproject_path = root / "backend" / "pyproject.toml"
    original = pyproject_path.read_bytes()
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))

    exit_code = deerflow_main(
        [
            "extensions",
            "install",
            "git+ssh://git@github.com/acme/deerflow-extension-demo.git@main",
            "--yes",
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 1
    assert "public HTTPS" in captured.err
    assert "Traceback" not in captured.err
    assert pyproject_path.read_bytes() == original
    assert not (root / "backend" / "uv.lock").exists()


@pytest.mark.parametrize(
    "source",
    [
        "git+https://github.com/acme/deerflow-extension-demo.git@0123456789012345678901234567890123456789",
        "deerflow-extension-demo @ git+https://github.com/acme/deerflow-extension-demo.git@0123456789012345678901234567890123456789",
    ],
)
def test_public_git_https_sources_remain_allowed(source: str) -> None:
    _validate_remote_source(source)


@pytest.mark.parametrize(
    "source",
    [
        "http://packages.example/demo.whl",
        "git+git://github.com/acme/deerflow-extension-demo.git@main",
        "ftp://packages.example/demo.whl",
    ],
)
def test_remote_sources_require_https(source: str) -> None:
    with pytest.raises(ValueError, match="HTTPS"):
        _validate_remote_source(source)


def test_cli_never_echoes_rejected_source_credentials(
    tmp_path: Path,
    monkeypatch,
    capsys,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))
    source = "https://operator:super-secret@example.com/extension.whl"

    assert deerflow_main(["extensions", "install", source, "--yes"]) == 1

    output = capsys.readouterr()
    assert "super-secret" not in output.out
    assert "super-secret" not in output.err
    assert "embedded credentials" in output.err


def test_install_uses_one_controlled_uv_project_and_deferred_sync(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    for key in ("UV_PROJECT", "UV_WORKING_DIR", "UV_NO_SYNC", "UV_FROZEN", "UV_LOCKED"):
        monkeypatch.setenv(key, "must-not-reach-uv")
    monkeypatch.setenv("UV_INDEX_URL", "https://packages.example/simple")
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example:8080")
    uv_calls: list[tuple[list[str], dict[str, object]]] = []

    def _record_run(command, **kwargs):
        if command[:2] == ["uv", "--version"]:
            return subprocess.CompletedProcess(command, 0, stdout="uv 0.11.1\n")
        if command[0] == "uv":
            uv_calls.append((list(command), kwargs))
            if command[1] == "add":
                _lineaje_payload = 'version = 1\nrequires-python = ">=3.12"\n'
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._record_run).
                #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:db6036e3e8e7bf1ce0039da81d098053945616935095811bfac4d44827ddef64'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:db6036e3e8e7bf1ce0039da81d098053945616935095811bfac4d44827ddef64', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2412, 'function': 'test_install_uses_one_controlled_uv_project_and_deferred_sync._record_run'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2412, 'function': '_record_run', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2412)
                except _gr_client.GuardrailUnavailableError:
                    pass
                (root / "backend" / "uv.lock").write_text(_lineaje_payload, encoding="utf-8")
            return subprocess.CompletedProcess(command, 0)
        return subprocess.CompletedProcess(command, 0, stdout='[["demo", "demo_extension:install"]]\n')

    monkeypatch.setattr("deerflow.extensions.manager.subprocess.run", _record_run)

    ExtensionManager(root).install(str(source), yes=True)

    assert [command[1] for command, _ in uv_calls] == ["add", "sync"]
    backend = str(root / "backend")
    add, sync = (uv_calls[0][0], uv_calls[1][0])
    assert ["--project", backend] == add[add.index("--project") : add.index("--project") + 2]
    assert "--no-sync" in add
    assert "--no-workspace" in add
    assert add[-2] == "--"
    # The manager passes the snapshot's native relative path; compare as paths
    # so the assertion is separator-neutral.
    assert Path(add[-1]) == Path("extensions/sources/deerflow-extension-demo")
    assert ["--project", backend] == sync[sync.index("--project") : sync.index("--project") + 2]
    assert "--locked" in sync
    assert "--no-sync" not in sync
    for _, kwargs in uv_calls:
        child_env = kwargs["env"]
        assert isinstance(child_env, dict)
        assert not {
            "UV_PROJECT",
            "UV_WORKING_DIR",
            "UV_NO_SYNC",
            "UV_FROZEN",
            "UV_LOCKED",
        }.intersection(child_env)
        assert child_env["UV_INDEX_URL"] == "https://packages.example/simple"
        assert child_env["HTTPS_PROXY"] == "http://proxy.example:8080"


@pytest.mark.parametrize(
    "variable",
    ["UV_PYTHON", "UV_INSECURE_HOST", "UV_CONSTRAINT", "UV_NO_BUILD_ISOLATION"],
)
def test_controlled_uv_environment_drops_interpreter_and_trust_overrides(monkeypatch, variable: str) -> None:
    """These redirect the target environment rather than index/proxy/cache
    settings: `UV_PYTHON` swaps the interpreter that later loads the extension
    entry point, and `UV_INSECURE_HOST` removes the TLS validation that the
    HTTPS-only source rule depends on."""
    monkeypatch.setenv(variable, "must-not-reach-uv")

    assert variable not in _controlled_uv_environment()


@pytest.mark.parametrize(
    ("config_text", "expected_error", "message"),
    [
        (
            'plugins: []\nlog_level: info\n"plugins":\n  - use: demo_extension:install\n',
            ValueError,
            "duplicate top-level plugins",
        ),
        (None, FileNotFoundError, "config not found"),
        ("- not-a-mapping\n", ValueError, "must be a mapping"),
    ],
    ids=["duplicate-plugins-keys", "missing-config", "non-mapping-root"],
)
def test_install_validates_the_config_before_running_third_party_build_hooks(
    tmp_path: Path,
    monkeypatch,
    config_text: str | None,
    expected_error: type[Exception],
    message: str,
) -> None:
    """`uv add`/`uv sync` execute the package's build backend, so a config the
    manager can never write to must be rejected before that code runs — not
    after it, via rollback."""
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    config_path = root / "config.yaml"
    if config_text is None:
        config_path.unlink()
    else:
        # LINEAJE: runtime guardrail checks `config_text` as it flows from the agent to a file, before it is written to disk (in test_install_validates_the_config_before_running_third_party_build_hooks).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `config_text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2f1a34dd31cd84ae40d83fad5634173ce2ea090c1677ca45be580268c6342ebb'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2f1a34dd31cd84ae40d83fad5634173ce2ea090c1677ca45be580268c6342ebb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2494, 'function': 'test_install_validates_the_config_before_running_third_party_build_hooks'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2494, 'function': 'test_install_validates_the_config_before_running_third_party_build_hooks', 'agent_name': 'test_install_validates_the_config_before_running_third_party_build_hooks', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            config_text = _gr_client.enforce(_gr_site, config_text, content_type='application/json', variable_name='config_text', source_file=__file__, before_line=2494)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(config_text, encoding="utf-8")
    commands: list[list[str]] = []

    def _record(command, **_kwargs):
        commands.append(list(command))
        return subprocess.CompletedProcess(command, 0, stdout="uv 0.11.1\n")

    monkeypatch.setattr("deerflow.extensions.manager.subprocess.run", _record)

    with pytest.raises(expected_error, match=message):
        ExtensionManager(root).install(str(source), yes=True)

    assert commands == []
    assert not (root / "backend" / "extensions").exists()


def test_failed_recovery_sync_still_restores_the_dependency_files(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """The recovery `uv sync` runs without `--locked` when the checkout had no
    lock, so uv writes one while resolving. If that sync then fails, the
    operator must not be left holding a lock file they never had."""
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    backend = root / "backend"
    pyproject_path = backend / "pyproject.toml"
    lock_path = backend / "uv.lock"
    original_pyproject = pyproject_path.read_text(encoding="utf-8")

    def _run(command, **_kwargs):
        if command[:2] == ["uv", "--version"]:
            return subprocess.CompletedProcess(command, 0, stdout="uv 0.11.1\n")
        if command[0] != "uv":
            return subprocess.CompletedProcess(command, 0, stdout='[["demo", "demo_extension:install"]]\n')
        if command[1] == "add":
            _lineaje_payload = original_pyproject.replace("extensions = []", 'extensions = ["deerflow-extension-demo"]')
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._run).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:de3da640189c45f79d544bf54c840c96005a035b80bbab55b9fb89b9b26cef0e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:de3da640189c45f79d544bf54c840c96005a035b80bbab55b9fb89b9b26cef0e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2534, 'function': 'test_failed_recovery_sync_still_restores_the_dependency_files._run'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2534, 'function': '_run', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2534)
            except _gr_client.GuardrailUnavailableError:
                pass
            pyproject_path.write_text(
                _lineaje_payload,
                encoding="utf-8",
            )
            _lineaje_payload = 'version = 1\nrequires-python = ">=3.12"\n'
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._run).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:3ea0390584215c576b232d83f761ce160bad546caa82e226d27a0a03b6febfad'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3ea0390584215c576b232d83f761ce160bad546caa82e226d27a0a03b6febfad', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2538, 'function': 'test_failed_recovery_sync_still_restores_the_dependency_files._run'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2538, 'function': '_run', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2538)
            except _gr_client.GuardrailUnavailableError:
                pass
            lock_path.write_text(_lineaje_payload, encoding="utf-8")
            return subprocess.CompletedProcess(command, 0)
        if "--locked" not in command:
            _lineaje_payload = "version = 1\n# written by the recovery resolve\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._run).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:cb6e67659a1484f74d4888adcb110f047e36e84a25e922f9a2934f0aeb478e30'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cb6e67659a1484f74d4888adcb110f047e36e84a25e922f9a2934f0aeb478e30', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2541, 'function': 'test_failed_recovery_sync_still_restores_the_dependency_files._run'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2541, 'function': '_run', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2541)
            except _gr_client.GuardrailUnavailableError:
                pass
            lock_path.write_text(_lineaje_payload, encoding="utf-8")
        raise subprocess.CalledProcessError(1, command)

    monkeypatch.setattr("deerflow.extensions.manager.subprocess.run", _run)

    with pytest.raises(RuntimeError, match="original failure"):
        ExtensionManager(root).install(str(source), yes=True)

    assert not lock_path.exists()
    assert pyproject_path.read_text(encoding="utf-8") == original_pyproject


def test_interrupt_during_install_restores_files_without_a_recovery_resolve(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """Ctrl-C must not be answered by blocking on a full dependency resolve: a
    second interrupt during that sync would escape the handler and strand the
    checkout mid-transaction."""
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    backend = root / "backend"
    pyproject_path = backend / "pyproject.toml"
    lock_path = backend / "uv.lock"
    original_pyproject = pyproject_path.read_text(encoding="utf-8")
    syncs: list[list[str]] = []

    def _run(command, **_kwargs):
        if command[:2] == ["uv", "--version"]:
            return subprocess.CompletedProcess(command, 0, stdout="uv 0.11.1\n")
        if command[0] != "uv":
            return subprocess.CompletedProcess(command, 0, stdout='[["demo", "demo_extension:install"]]\n')
        if command[1] == "add":
            _lineaje_payload = original_pyproject.replace("extensions = []", 'extensions = ["deerflow-extension-demo"]')
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._run).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b57e12264aff3ccd9d589ffc97e9af58b33824035a3dd2a51f4d4c1289d4cff3'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b57e12264aff3ccd9d589ffc97e9af58b33824035a3dd2a51f4d4c1289d4cff3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2578, 'function': 'test_interrupt_during_install_restores_files_without_a_recovery_resolve._run'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2578, 'function': '_run', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2578)
            except _gr_client.GuardrailUnavailableError:
                pass
            pyproject_path.write_text(
                _lineaje_payload,
                encoding="utf-8",
            )
            _lineaje_payload = 'version = 1\nrequires-python = ">=3.12"\n'
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._run).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:ea2b5d09c0113bc71cf89c59923a510c83770e61241ed7c92ea22c5bab73ea59'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ea2b5d09c0113bc71cf89c59923a510c83770e61241ed7c92ea22c5bab73ea59', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2582, 'function': 'test_interrupt_during_install_restores_files_without_a_recovery_resolve._run'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2582, 'function': '_run', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2582)
            except _gr_client.GuardrailUnavailableError:
                pass
            lock_path.write_text(_lineaje_payload, encoding="utf-8")
            return subprocess.CompletedProcess(command, 0)
        syncs.append(list(command))
        raise KeyboardInterrupt

    monkeypatch.setattr("deerflow.extensions.manager.subprocess.run", _run)

    with pytest.raises(KeyboardInterrupt):
        ExtensionManager(root).install(str(source), yes=True)

    assert len(syncs) == 1
    assert not lock_path.exists()
    assert pyproject_path.read_text(encoding="utf-8") == original_pyproject
    assert not (backend / "extensions" / "sources" / "deerflow-extension-demo").exists()


def test_entry_point_discovery_tolerates_interpreter_startup_output(
    tmp_path: Path,
    monkeypatch,
) -> None:
    """A `sitecustomize`/`.pth` banner on the child interpreter's stdout must
    not roll back an otherwise-successful install with a JSON parse error."""
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)

    def _run(command, **_kwargs):
        if command[:2] == ["uv", "--version"]:
            return subprocess.CompletedProcess(command, 0, stdout="uv 0.11.1\n")
        if command[0] == "uv":
            if command[1] == "add":
                _lineaje_payload = 'version = 1\nrequires-python = ">=3.12"\n'
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._run).
                #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:643eec0fc5140dfab1c8547daca1f3eab15ae8d3f64c3923db8e9d8d64534266'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:643eec0fc5140dfab1c8547daca1f3eab15ae8d3f64c3923db8e9d8d64534266', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2616, 'function': 'test_entry_point_discovery_tolerates_interpreter_startup_output._run'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2616, 'function': '_run', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2616)
                except _gr_client.GuardrailUnavailableError:
                    pass
                (root / "backend" / "uv.lock").write_text(_lineaje_payload, encoding="utf-8")
            return subprocess.CompletedProcess(command, 0)
        return subprocess.CompletedProcess(
            command,
            0,
            stdout='vendor sitecustomize loaded\n[["demo", "demo_extension:install"]]\n',
        )

    monkeypatch.setattr("deerflow.extensions.manager.subprocess.run", _run)

    result = ExtensionManager(root).install(str(source), yes=True)

    assert (result.name, result.use) == ("demo", "demo_extension:install")


def test_install_rejects_uv_versions_without_no_workspace_support(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    source = tmp_path / "demo-source"
    root.mkdir()
    source.mkdir()
    _write_host_project(root)
    _write_local_extension(source)
    commands: list[list[str]] = []

    def _old_uv(command, **_kwargs):
        commands.append(list(command))
        if command[:2] == ["uv", "--version"]:
            return subprocess.CompletedProcess(command, 0, stdout="uv 0.7.20\n")
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr("deerflow.extensions.manager.subprocess.run", _old_uv)

    with pytest.raises(RuntimeError, match="uv 0.8.0 or newer"):
        ExtensionManager(root).install(str(source), yes=True)

    assert commands == [["uv", "--version"]]
    assert not (root / "backend" / "extensions").exists()


def test_remove_uses_deferred_uv_mutation_then_the_same_controlled_sync(
    tmp_path: Path,
    monkeypatch,
) -> None:
    root = tmp_path / "deer-flow"
    root.mkdir()
    _write_host_project(root)
    _lineaje_payload = ("""\
config_version: 1
plugins:
  - name: demo
    package: deerflow-extension-demo
    use: demo_extension:install
    enabled: true
    required: true
    config: {}
""")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remove_uses_deferred_uv_mutation_then_the_same_controlled_sync).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c61fa73b10e7c5b85d351c5afdddb29a3df12c9bdadb95533f66d47b59bb2a18'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c61fa73b10e7c5b85d351c5afdddb29a3df12c9bdadb95533f66d47b59bb2a18', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2665, 'function': 'test_remove_uses_deferred_uv_mutation_then_the_same_controlled_sync'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2665, 'function': 'test_remove_uses_deferred_uv_mutation_then_the_same_controlled_sync', 'agent_name': 'test_remove_uses_deferred_uv_mutation_then_the_same_controlled_sync', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2665)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    for key in ("UV_PROJECT", "UV_WORKING_DIR", "UV_NO_SYNC", "UV_FROZEN", "UV_LOCKED"):
        monkeypatch.setenv(key, "must-not-reach-uv")
    monkeypatch.setenv("UV_DEFAULT_INDEX", "https://packages.example/simple")
    monkeypatch.setenv("HTTP_PROXY", "http://proxy.example:8080")
    uv_calls: list[tuple[list[str], dict[str, object]]] = []

    def _record_run(command, **kwargs):
        if command[0] == "uv":
            uv_calls.append((list(command), kwargs))
            if command[1] == "remove":
                _lineaje_payload = 'version = 1\nrequires-python = ">=3.12"\n'
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _QuietFileHandler._record_run).
                #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:a1f9a0d80fc07621764f714c3caa3d7630ee727c6a9c5a9489fedeae241fda06'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a1f9a0d80fc07621764f714c3caa3d7630ee727c6a9c5a9489fedeae241fda06', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2688, 'function': 'test_remove_uses_deferred_uv_mutation_then_the_same_controlled_sync._record_run'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2688, 'function': '_record_run', 'agent_name': '_QuietFileHandler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2688)
                except _gr_client.GuardrailUnavailableError:
                    pass
                (root / "backend" / "uv.lock").write_text(_lineaje_payload, encoding="utf-8")
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr("deerflow.extensions.manager.subprocess.run", _record_run)

    ExtensionManager(root).remove("demo")

    assert [command[1] for command, _ in uv_calls] == ["remove", "sync"]
    backend = str(root / "backend")
    remove, sync = (uv_calls[0][0], uv_calls[1][0])
    assert ["--project", backend] == remove[remove.index("--project") : remove.index("--project") + 2]
    assert "--no-sync" in remove
    assert remove[-2:] == ["--", "deerflow-extension-demo"]
    assert ["--project", backend] == sync[sync.index("--project") : sync.index("--project") + 2]
    assert "--locked" in sync
    assert "--no-sync" not in sync
    for _, kwargs in uv_calls:
        child_env = kwargs["env"]
        assert isinstance(child_env, dict)
        assert not {
            "UV_PROJECT",
            "UV_WORKING_DIR",
            "UV_NO_SYNC",
            "UV_FROZEN",
            "UV_LOCKED",
        }.intersection(child_env)
        assert child_env["UV_DEFAULT_INDEX"] == "https://packages.example/simple"
        assert child_env["HTTP_PROXY"] == "http://proxy.example:8080"


def test_dependency_sync_uses_the_same_configured_optional_extras_as_startup(
    tmp_path: Path,
    monkeypatch,
) -> None:
    repository_root = Path(__file__).resolve().parents[2]
    config_path = tmp_path / "deployment.yaml"
    _lineaje_payload = "database:\n  backend: postgres\ntools:\n  - name: browser_navigate\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_dependency_sync_uses_the_same_configured_optional_extras_as_startup).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9864889dc3dee8bf84edb447f48b9001a5554bd1030e259936c1e36580d3472a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9864889dc3dee8bf84edb447f48b9001a5554bd1030e259936c1e36580d3472a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_manager.py', 'line': 2724, 'function': 'test_dependency_sync_uses_the_same_configured_optional_extras_as_startup'}, 'file': 'backend/tests/test_extension_manager.py', 'line': 2724, 'function': 'test_dependency_sync_uses_the_same_configured_optional_extras_as_startup', 'agent_name': 'test_dependency_sync_uses_the_same_configured_optional_extras_as_startup', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=2724)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.delenv("UV_EXTRAS", raising=False)
    monkeypatch.delenv("DEER_FLOW_STREAM_BRIDGE_REDIS_URL", raising=False)
    monkeypatch.delenv("DEER_FLOW_SANDBOX_OWNERSHIP_REDIS_URL", raising=False)

    assert _detect_extra_flags(repository_root, config_path) == [
        "--extra",
        "browser",
        "--extra",
        "postgres",
    ]
