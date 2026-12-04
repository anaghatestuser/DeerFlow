"""Issue #2873 regression — the public Sandbox API must honor the documented
/mnt/user-data contract uniformly across implementations.

Today AIO sandbox already accepts /mnt/user-data/... paths directly because the
container has those paths bind-mounted per-thread. LocalSandbox, however,
externalises that translation to ``deerflow.sandbox.tools`` via ``thread_data``,
so any caller that bypasses tools.py (e.g. ``uploads.py`` syncing files into a
remote sandbox via ``sandbox.update_file(virtual_path, ...)``) sees inconsistent
behaviour.

These tests pin down the **public Sandbox API boundary**: when a caller obtains
a ``LocalSandbox`` from ``LocalSandboxProvider.acquire(thread_id)`` and invokes
its abstract methods with documented virtual paths, those paths must resolve to
the thread's user-data directory automatically — no tools.py / thread_data
shim required.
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


import errno
import os
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from deerflow.config.sandbox_config import SandboxConfig
from deerflow.sandbox.local.local_sandbox import LocalSandbox
from deerflow.sandbox.local.local_sandbox_provider import LocalSandboxProvider
from deerflow.sandbox.search import truncate_line


def _build_config(skills_dir: Path) -> SimpleNamespace:
    """Minimal app config covering what ``LocalSandboxProvider`` reads at init."""
    return SimpleNamespace(
        skills=SimpleNamespace(
            container_path="/mnt/skills",
            get_skills_path=lambda: skills_dir,
            use="deerflow.skills.storage.local_skill_storage:LocalSkillStorage",
        ),
        sandbox=SandboxConfig(use="deerflow.sandbox.local:LocalSandboxProvider", mounts=[]),
    )


@pytest.fixture
def isolated_paths(monkeypatch, tmp_path):
    """Redirect ``get_paths().base_dir`` to ``tmp_path`` and reset its singleton.

    Without this, per-thread directories would be created under the developer's
    real ``.deer-flow/`` tree.
    """
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    from deerflow.config import paths as paths_module

    monkeypatch.setattr(paths_module, "_paths", None)
    yield tmp_path
    monkeypatch.setattr(paths_module, "_paths", None)


@pytest.fixture
def provider(isolated_paths, tmp_path):
    """Provider with a real skills dir and no custom mounts."""
    skills_dir = tmp_path / "skills"
    skills_dir.mkdir()
    cfg = _build_config(skills_dir)
    with patch("deerflow.config.get_app_config", return_value=cfg):
        yield LocalSandboxProvider()


# ──────────────────────────────────────────────────────────────────────────
# 1. Direct Sandbox API accepts the virtual path contract for ``acquire(tid)``
# ──────────────────────────────────────────────────────────────────────────


def test_acquire_with_thread_id_returns_per_thread_id(provider):
    sandbox_id = provider.acquire("alpha", user_id="default")
    assert sandbox_id == "local:default:alpha"


def test_acquire_with_thread_id_uses_uniform_user_scoped_id(provider):
    assert provider.acquire("alpha", user_id="alice") == "local:alice:alpha"


def test_acquire_without_thread_id_remains_legacy_local_id(provider):
    """Backward-compat: ``acquire()`` with no thread keeps the singleton id."""
    assert provider.acquire() == "local"
    assert provider.acquire(None) == "local"


def test_write_then_read_via_public_api_with_virtual_path(provider):
    sandbox_id = provider.acquire("alpha")
    sbx = provider.get(sandbox_id)
    assert sbx is not None

    virtual = "/mnt/user-data/workspace/hello.txt"
    sbx.write_file(virtual, "hi there")
    assert sbx.read_file(virtual) == "hi there"


def test_read_file_rejects_a_file_above_the_download_limit(provider, monkeypatch):
    """An unbounded full read could exhaust the Gateway; the gate needs EFBIG."""
    import deerflow.sandbox.local.local_sandbox as local_module

    monkeypatch.setattr(local_module, "DEFAULT_DOWNLOAD_LIMIT", 64)
    sbx = provider.get(provider.acquire("alpha"))
    virtual = "/mnt/user-data/workspace/big.log"
    at_limit = "é" * 32
    sbx.write_file(virtual, at_limit)
    assert sbx.read_file(virtual) == at_limit
    assert sbx.read_file(virtual, start_line=1, end_line=1) == at_limit

    sbx.write_file(virtual, at_limit + "x")
    # Both a full and a ranged read are bounded, like the remote providers.
    for kwargs in ({}, {"start_line": 1, "end_line": 1}):
        with pytest.raises(OSError) as raised:
            sbx.read_file(virtual, **kwargs)
        assert raised.value.errno == errno.EFBIG


@pytest.mark.parametrize(
    "bounds",
    [{}, {"start_line": 2, "end_line": 2}, {"end_line": 1}],
    ids=["full", "range-past-limit", "range-before-limit"],
)
def test_read_file_rejects_growth_after_size_check(provider, monkeypatch, bounds):
    import deerflow.sandbox.local.local_sandbox as local_module

    monkeypatch.setattr(local_module, "DEFAULT_DOWNLOAD_LIMIT", 64)
    sbx = provider.get(provider.acquire("alpha"))
    virtual = "/mnt/user-data/workspace/growing.log"
    sbx.write_file(virtual, "log\n" + "x" * 60)

    @contextmanager
    def open_growing_file(path, *args, **kwargs):
        with open(path, *args, **kwargs) as stream:
            # Simulate a writer appending after the size check with a reader open.
            with open(path, "ab") as writer:
                _lineaje_payload = b"x"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in open_growing_file).
                #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:5c7bd5fa1972880f8e9a8c4d47754258d317af56af1fca02e16c1adafaf6b86d'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5c7bd5fa1972880f8e9a8c4d47754258d317af56af1fca02e16c1adafaf6b86d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 140, 'function': 'test_read_file_rejects_growth_after_size_check.open_growing_file'}, 'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 140, 'function': 'open_growing_file', 'agent_name': 'open_growing_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=140)
                except _gr_client.GuardrailUnavailableError:
                    pass
                writer.write(_lineaje_payload)
            yield stream

    monkeypatch.setattr(local_module, "open", open_growing_file, raising=False)
    with pytest.raises(OSError) as raised:
        sbx.read_file(virtual, **bounds)
    assert raised.value.errno == errno.EFBIG
    assert raised.value.filename == virtual


def test_list_dir_via_public_api_with_virtual_path(provider):
    sandbox_id = provider.acquire("alpha")
    sbx = provider.get(sandbox_id)
    sbx.write_file("/mnt/user-data/workspace/foo.txt", "x")
    entries = sbx.list_dir("/mnt/user-data/workspace")
    # entries should be reverse-resolved back to the virtual prefix
    assert any("/mnt/user-data/workspace/foo.txt" in e for e in entries)


def test_execute_command_with_virtual_path(provider):
    sandbox_id = provider.acquire("alpha")
    sbx = provider.get(sandbox_id)
    sbx.write_file("/mnt/user-data/uploads/note.txt", "payload")
    output = sbx.execute_command("ls /mnt/user-data/uploads")
    assert "note.txt" in output


def test_glob_with_virtual_path(provider):
    sandbox_id = provider.acquire("alpha")
    sbx = provider.get(sandbox_id)
    sbx.write_file("/mnt/user-data/outputs/report.md", "# r")
    matches, _ = sbx.glob("/mnt/user-data/outputs", "*.md")
    assert any(m.endswith("/mnt/user-data/outputs/report.md") for m in matches)


def test_grep_with_virtual_path(provider):
    sandbox_id = provider.acquire("alpha")
    sbx = provider.get(sandbox_id)
    sbx.write_file("/mnt/user-data/workspace/findme.txt", "needle line\nother line")
    matches, _ = sbx.grep("/mnt/user-data/workspace", "needle", literal=True)
    assert matches
    assert matches[0].path.endswith("/mnt/user-data/workspace/findme.txt")


def _host_dir(sbx, container_path: str) -> str:
    return os.path.realpath(next(m.local_path for m in sbx.path_mappings if m.container_path == container_path))


def test_grep_lines_show_virtual_paths_that_write_file_stored_as_host_paths(provider):
    sbx = provider.get(provider.acquire("alpha"))
    host_workspace = _host_dir(sbx, "/mnt/user-data/workspace")
    sbx.write_file("/mnt/user-data/workspace/run.py", 'DATA = "/mnt/user-data/workspace/data.csv"\n')
    # Pin the scenario: a code file stores the host path on disk.
    assert host_workspace in (Path(host_workspace) / "run.py").read_text()

    # A fresh sandbox over the same mounts stands in for a Gateway restart or an
    # LRU eviction, which forgets which files write_file wrote.
    restarted = LocalSandbox(sbx.id, path_mappings=sbx.path_mappings)
    for sandbox in (sbx, restarted):
        matches, _ = sandbox.grep("/mnt/user-data/workspace", "DATA =")
        assert [(m.path, m.line) for m in matches] == [("/mnt/user-data/workspace/run.py", 'DATA = "/mnt/user-data/workspace/data.csv"')]


@pytest.mark.skipif(os.name != "posix", reason="filenames with ':' and a symlink fixture need POSIX")
def test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation(provider):
    sbx = provider.get(provider.acquire("alpha"))
    host_workspace = Path(_host_dir(sbx, "/mnt/user-data/workspace"))
    (host_workspace / "data").mkdir()
    _lineaje_payload = "old"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9aebe96e3444b98653ee32c4e059d6b0594244b6f4881624918562c3aa184284'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9aebe96e3444b98653ee32c4e059d6b0594244b6f4881624918562c3aa184284', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 208, 'function': 'test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation'}, 'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 208, 'function': 'test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation', 'agent_name': 'test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=208)
    except _gr_client.GuardrailUnavailableError:
        pass
    (host_workspace / "cache:old.txt").write_text(_lineaje_payload)
    _lineaje_payload = "report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:29237c8da67d0e6e0ce9a40fd9ecda8c28984ac59e1b021e68df944a31f2eb39'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:29237c8da67d0e6e0ce9a40fd9ecda8c28984ac59e1b021e68df944a31f2eb39', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 209, 'function': 'test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation'}, 'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 209, 'function': 'test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation', 'agent_name': 'test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=209)
    except _gr_client.GuardrailUnavailableError:
        pass
    (host_workspace / "report(1).txt").write_text(_lineaje_payload)
    # Unrelated links at the prefixes the output scanner stops at.
    (host_workspace / "cache").symlink_to("data")
    (host_workspace / "report").symlink_to("data")
    sbx.write_file("/mnt/user-data/workspace/run.py", 'OLD = "/mnt/user-data/workspace/cache:old.txt"\n')
    # Pin the scenario: the stored script names the existing file.
    assert f'"{host_workspace}/cache:old.txt"' in (host_workspace / "run.py").read_text()
    _lineaje_payload = f"cat {host_workspace}/report(1).txt\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a140d96d8d5ef906eedcc9ec2fa6effc5ed1ff38915427bb884a2fee6524d55d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a140d96d8d5ef906eedcc9ec2fa6effc5ed1ff38915427bb884a2fee6524d55d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 216, 'function': 'test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation'}, 'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 216, 'function': 'test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation', 'agent_name': 'test_grep_lines_keep_filenames_that_the_path_scanner_cuts_at_punctuation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=216)
    except _gr_client.GuardrailUnavailableError:
        pass
    (host_workspace / "notes.sh").write_text(_lineaje_payload)

    old, _ = sbx.grep("/mnt/user-data/workspace", "OLD =")
    report, _ = sbx.grep("/mnt/user-data/workspace", "cat ")

    assert [m.line for m in old] == ['OLD = "/mnt/user-data/workspace/cache:old.txt"']
    assert [m.line for m in report] == ["cat /mnt/user-data/workspace/report(1).txt"]


def test_grep_line_is_shortened_after_host_paths_become_virtual(provider):
    sbx = provider.get(provider.acquire("alpha"))
    host_workspace = _host_dir(sbx, "/mnt/user-data/workspace")
    # The host path straddles the summary cut; shortening first would keep a
    # fragment of it that no longer matches a mount.
    shown = f'{"#" * 150} "/mnt/user-data/workspace/data.csv" {"y" * 60}'
    sbx.write_file("/mnt/user-data/workspace/long.py", shown + "\n")
    assert host_workspace in (Path(host_workspace) / "long.py").read_text()

    matches, _ = sbx.grep("/mnt/user-data/workspace", "data.csv", literal=True)

    assert [m.line for m in matches] == [truncate_line(shown)]


def test_grep_lines_under_skill_category_mounts_show_virtual_paths(provider):
    sbx = provider.get(provider.acquire("alpha"))
    host_workspace = _host_dir(sbx, "/mnt/user-data/workspace")
    skill_dir = Path(_host_dir(sbx, "/mnt/skills/public")) / "demo"
    skill_dir.mkdir(parents=True)
    _lineaje_payload = f"input: {host_workspace}/data.csv\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_grep_lines_under_skill_category_mounts_show_virtual_paths).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:22d5112d3f0b58034cae882b2ed17643cfd5cfc023f208b06c0952900491e335'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:22d5112d3f0b58034cae882b2ed17643cfd5cfc023f208b06c0952900491e335', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 244, 'function': 'test_grep_lines_under_skill_category_mounts_show_virtual_paths'}, 'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 244, 'function': 'test_grep_lines_under_skill_category_mounts_show_virtual_paths', 'agent_name': 'test_grep_lines_under_skill_category_mounts_show_virtual_paths', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=244)
    except _gr_client.GuardrailUnavailableError:
        pass
    (skill_dir / "SKILL.md").write_text(_lineaje_payload)

    matches, _ = sbx.grep("/mnt/skills", "input:")

    assert [(m.path, m.line) for m in matches] == [("/mnt/skills/public/demo/SKILL.md", "input: /mnt/user-data/workspace/data.csv")]


def test_execute_command_lists_aggregate_user_data_root(provider):
    """``ls /mnt/user-data`` (the parent prefix itself) must list the three
    subdirs — matching the AIO container's natural filesystem view."""
    sandbox_id = provider.acquire("alpha")
    sbx = provider.get(sandbox_id)
    # Touch all three subdirs so they materialise on disk
    sbx.write_file("/mnt/user-data/workspace/.keep", "")
    sbx.write_file("/mnt/user-data/uploads/.keep", "")
    sbx.write_file("/mnt/user-data/outputs/.keep", "")
    output = sbx.execute_command("ls /mnt/user-data")
    assert "workspace" in output
    assert "uploads" in output
    assert "outputs" in output


@pytest.mark.parametrize("path", ["/mnt/user-data", "/mnt/user-data/"])
def test_ls_tool_lists_aggregate_user_data_root(provider, path):
    """The tool layer lists the root the provider maps, but only its three
    allowed dirs: files and directories planted directly under it stay hidden."""
    from deerflow.config.paths import get_paths
    from deerflow.sandbox.tools import ls_tool

    sandbox_id = provider.acquire("alpha", user_id="alice")
    sbx = provider.get(sandbox_id)
    sbx.write_file("/mnt/user-data/uploads/report.txt", "ready")
    paths = get_paths()
    user_data = paths.sandbox_user_data_dir("alpha", user_id="alice")
    _lineaje_payload = "PROVIDER_SECRET"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_ls_tool_lists_aggregate_user_data_root).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d0ffc859405127594d481ee34867caf11978fff7bcaf9c4a578155edbd5d47c0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0ffc859405127594d481ee34867caf11978fff7bcaf9c4a578155edbd5d47c0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 278, 'function': 'test_ls_tool_lists_aggregate_user_data_root'}, 'file': 'backend/tests/test_local_sandbox_virtual_path_contract.py', 'line': 278, 'function': 'test_ls_tool_lists_aggregate_user_data_root', 'agent_name': 'test_ls_tool_lists_aggregate_user_data_root', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=278)
    except _gr_client.GuardrailUnavailableError:
        pass
    (user_data / "private.txt").write_text(_lineaje_payload, encoding="utf-8")
    (user_data / "extra").mkdir()
    runtime = SimpleNamespace(
        state={
            "sandbox": {"sandbox_id": sandbox_id},
            "thread_data": {
                "workspace_path": str(paths.sandbox_work_dir("alpha", user_id="alice")),
                "uploads_path": str(paths.sandbox_uploads_dir("alpha", user_id="alice")),
                "outputs_path": str(paths.sandbox_outputs_dir("alpha", user_id="alice")),
            },
        },
        context={"thread_id": "alpha", "user_id": "alice"},
    )

    with patch("deerflow.sandbox.tools.ensure_sandbox_initialized", return_value=sbx):
        result = ls_tool.func(runtime=runtime, description="list user data", path=path)

    for name in ("workspace", "uploads", "outputs"):
        assert f"/mnt/user-data/{name}" in result
    assert "/mnt/user-data/uploads/report.txt" in result
    assert "private.txt" not in result
    assert "extra" not in result
    assert str(paths.base_dir) not in result


def test_list_dir_on_user_data_root_does_not_duplicate_subdir_mounts(provider):
    """Regression: ``list_dir``'s virtual sub-directory overlay must not
    double-list a mount that the underlying scan already found.

    The overlay compared a bare child name (e.g. "workspace") against
    ``existing_dirs``, which holds full container paths (e.g.
    "/mnt/user-data/workspace") -- so the containment guard never matched and
    each of workspace/uploads/outputs (real nested subdirectories the plain
    scan already discovers) was appended a second time.
    """
    sandbox_id = provider.acquire("alpha")
    sbx = provider.get(sandbox_id)
    # Touch all three subdirs so they materialise on disk and are found by the
    # underlying (non-overlay) directory scan.
    sbx.write_file("/mnt/user-data/workspace/.keep", "")
    sbx.write_file("/mnt/user-data/uploads/.keep", "")
    sbx.write_file("/mnt/user-data/outputs/.keep", "")

    entries = sbx.list_dir("/mnt/user-data")

    for subdir in ("workspace", "uploads", "outputs"):
        matches = [e for e in entries if e.rstrip("/") == f"/mnt/user-data/{subdir}"]
        assert len(matches) == 1, f"{subdir} listed {len(matches)} time(s), expected exactly 1: {entries}"


def test_list_dir_on_skills_root_lists_category_mounts(provider):
    """Regression: with the default (non-policy-scoped) mount layout there is
    no mapping for the aggregate ``/mnt/skills`` root itself — only the four
    category mounts (public/custom/legacy/integrations), each pointing at its
    own host directory. The root must still be listable: the virtual
    sub-directory overlay in ``list_dir`` exists exactly so the agent can
    discover the categories via ``ls /mnt/skills``, but the host ``list_dir``
    on the unmapped root raised ``FileNotFoundError`` before the overlay ran.
    """
    sandbox_id = provider.acquire("alpha")
    sbx = provider.get(sandbox_id)

    # Pin the scenario: the default category layout, no aggregate root mapping.
    mounted = {m.container_path for m in sbx.path_mappings}
    assert "/mnt/skills" not in mounted
    assert mounted >= {"/mnt/skills/public", "/mnt/skills/custom", "/mnt/skills/legacy", "/mnt/skills/integrations"}

    entries = sbx.list_dir("/mnt/skills")

    assert entries == [
        "/mnt/skills/custom/",
        "/mnt/skills/integrations/",
        "/mnt/skills/legacy/",
        "/mnt/skills/public/",
    ]


def test_update_file_with_virtual_path_for_remote_sync_scenario(provider):
    """This is the exact code path used by ``uploads.py:282`` and ``feishu.py:389``.

    They build a ``virtual_path`` like ``/mnt/user-data/uploads/foo.pdf`` and hand
    raw bytes to the sandbox. Before this fix LocalSandbox would try to write to
    the literal host path ``/mnt/user-data/uploads/foo.pdf`` and fail.
    """
    sandbox_id = provider.acquire("alpha")
    sbx = provider.get(sandbox_id)
    sbx.update_file("/mnt/user-data/uploads/blob.bin", b"\x00\x01\x02binary")
    assert sbx.read_file("/mnt/user-data/uploads/blob.bin").startswith("\x00\x01\x02")


# ──────────────────────────────────────────────────────────────────────────
# 2. Per-thread isolation (no cross-thread state leaks)
# ──────────────────────────────────────────────────────────────────────────


def test_two_threads_get_distinct_sandboxes(provider):
    sid_a = provider.acquire("alpha")
    sid_b = provider.acquire("beta")
    assert sid_a != sid_b

    sbx_a = provider.get(sid_a)
    sbx_b = provider.get(sid_b)
    assert sbx_a is not sbx_b


def test_per_thread_user_data_mapping_isolated(provider, isolated_paths):
    """Files written via one thread's sandbox must not be visible through another."""
    sid_a = provider.acquire("alpha")
    sid_b = provider.acquire("beta")
    sbx_a = provider.get(sid_a)
    sbx_b = provider.get(sid_b)

    sbx_a.write_file("/mnt/user-data/workspace/secret.txt", "alpha-only")
    # The same virtual path resolves to a different host path in thread "beta"
    with pytest.raises(FileNotFoundError):
        sbx_b.read_file("/mnt/user-data/workspace/secret.txt")


def test_same_thread_different_users_are_isolated(provider):
    """Channel/user-scoped mounts must not reuse another user's local mapping."""
    sid_alice = provider.acquire("alpha", user_id="alice")
    sid_bob = provider.acquire("alpha", user_id="bob")
    assert sid_alice != sid_bob

    sbx_alice = provider.get(sid_alice)
    sbx_bob = provider.get(sid_bob)
    assert sbx_alice is not sbx_bob

    sbx_alice.write_file("/mnt/user-data/outputs/report.md", "alice-only")
    with pytest.raises(FileNotFoundError):
        sbx_bob.read_file("/mnt/user-data/outputs/report.md")


def test_agent_written_paths_per_thread_isolation(provider):
    """``_agent_written_paths`` tracks files this sandbox wrote so reverse-resolve
    runs on read. The set must not leak across threads."""
    sid_a = provider.acquire("alpha")
    sid_b = provider.acquire("beta")
    sbx_a = provider.get(sid_a)
    sbx_b = provider.get(sid_b)
    sbx_a.write_file("/mnt/user-data/workspace/in-a.txt", "marker")
    assert sbx_a._agent_written_paths
    assert not sbx_b._agent_written_paths


# ──────────────────────────────────────────────────────────────────────────
# 3. Lifecycle: get / release / reset
# ──────────────────────────────────────────────────────────────────────────


def test_get_returns_cached_instance_for_known_id(provider):
    sid = provider.acquire("alpha")
    assert provider.get(sid) is provider.get(sid)


def test_get_unknown_id_returns_none(provider):
    assert provider.get("local:default:nonexistent") is None


def test_release_is_noop_keeps_instance_available(provider):
    """Local has no resources to release; the cached instance stays alive across
    turns so ``_agent_written_paths`` persists for reverse-resolve on later reads."""
    sid = provider.acquire("alpha")
    sbx_before = provider.get(sid)
    provider.release(sid)
    sbx_after = provider.get(sid)
    assert sbx_before is sbx_after


def test_reset_clears_both_generic_and_per_thread_caches(provider):
    provider.acquire()  # populate generic
    provider.acquire("alpha")  # populate per-thread
    assert provider._generic_sandbox is not None
    assert provider._thread_sandboxes

    provider.reset()
    assert provider._generic_sandbox is None
    assert not provider._thread_sandboxes


# ──────────────────────────────────────────────────────────────────────────
# 4. is_local_sandbox detects both generic and per-thread ids
# ──────────────────────────────────────────────────────────────────────────


def test_is_local_sandbox_accepts_generic_and_per_thread_id_formats():
    from deerflow.sandbox.tools import is_local_sandbox

    generic = SimpleNamespace(state={"sandbox": {"sandbox_id": "local"}}, context={})
    per_thread = SimpleNamespace(state={"sandbox": {"sandbox_id": "local:default:alpha"}}, context={})
    foreign = SimpleNamespace(state={"sandbox": {"sandbox_id": "aio-12345"}}, context={})
    unset = SimpleNamespace(state={}, context={})

    assert is_local_sandbox(generic) is True
    assert is_local_sandbox(per_thread) is True
    assert is_local_sandbox(foreign) is False
    assert is_local_sandbox(unset) is False


# ──────────────────────────────────────────────────────────────────────────
# 5. Concurrency safety (Copilot review feedback)
# ──────────────────────────────────────────────────────────────────────────


def test_concurrent_acquire_same_thread_yields_single_instance(provider):
    """Two threads racing on ``acquire("alpha")`` must share one LocalSandbox.

    Without the provider lock the check-then-act in ``acquire`` is non-atomic:
    both racers would see an empty cache, both would build their own
    LocalSandbox, and one would overwrite the other — losing the loser's
    ``_agent_written_paths`` and any in-flight state on it.
    """
    import threading
    import time

    from deerflow.sandbox.local import local_sandbox as local_sandbox_module

    # Force a wide race window by slowing the LocalSandbox constructor down.
    original_init = local_sandbox_module.LocalSandbox.__init__

    def slow_init(self, *args, **kwargs):
        time.sleep(0.05)
        original_init(self, *args, **kwargs)

    barrier = threading.Barrier(8)
    results: list[str] = []
    results_lock = threading.Lock()

    def racer():
        barrier.wait()
        sid = provider.acquire("alpha", user_id="default")
        with results_lock:
            results.append(sid)

    with patch.object(local_sandbox_module.LocalSandbox, "__init__", slow_init):
        threads = [threading.Thread(target=racer) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

    # Every racer must observe the same ``sandbox_id``…
    assert len(set(results)) == 1, f"Racers saw different ids: {results}"
    # …and the cache must hold exactly one instance for ``alpha``.
    assert len(provider._thread_sandboxes) == 1
    assert ("default", "alpha") in provider._thread_sandboxes


def test_concurrent_acquire_distinct_threads_yields_distinct_instances(provider):
    """Different thread_ids race-acquired in parallel each get their own sandbox."""
    import threading

    barrier = threading.Barrier(6)
    sids: dict[str, str] = {}
    lock = threading.Lock()

    def racer(name: str):
        barrier.wait()
        sid = provider.acquire(name, user_id="default")
        with lock:
            sids[name] = sid

    threads = [threading.Thread(target=racer, args=(f"t{i}",)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert set(sids.values()) == {f"local:default:t{i}" for i in range(6)}
    assert set(provider._thread_sandboxes.keys()) == {("default", f"t{i}") for i in range(6)}


# ──────────────────────────────────────────────────────────────────────────
# 6. Bounded memory growth (Copilot review feedback)
# ──────────────────────────────────────────────────────────────────────────


def test_thread_sandbox_cache_is_bounded(isolated_paths, tmp_path):
    """The LRU cap must evict the least-recently-used thread sandboxes once
    exceeded — otherwise long-running gateways would accumulate cache entries
    for every distinct ``thread_id`` ever served."""
    skills_dir = tmp_path / "skills"
    skills_dir.mkdir()
    cfg = _build_config(skills_dir)

    with patch("deerflow.config.get_app_config", return_value=cfg):
        provider = LocalSandboxProvider(max_cached_threads=3)

    for i in range(5):
        provider.acquire(f"t{i}", user_id="default")

    # Only the 3 most-recent thread_ids should be retained.
    assert set(provider._thread_sandboxes.keys()) == {("default", "t2"), ("default", "t3"), ("default", "t4")}
    assert provider.get("local:default:t0") is None
    assert provider.get("local:default:t4") is not None


def test_lru_promotes_recently_used_thread(isolated_paths, tmp_path):
    """``get`` on a cached thread should mark it as most-recently used so a
    later acquire-storm doesn't evict an active thread that is being polled."""
    skills_dir = tmp_path / "skills"
    skills_dir.mkdir()
    cfg = _build_config(skills_dir)

    with patch("deerflow.config.get_app_config", return_value=cfg):
        provider = LocalSandboxProvider(max_cached_threads=3)

    for name in ["a", "b", "c"]:
        provider.acquire(name, user_id="default")
    # Touch "a" via ``get`` so it becomes most-recently used.
    provider.get("local:default:a")
    # Adding a fourth thread should evict "b" (the new LRU), not "a".
    provider.acquire("d", user_id="default")

    assert ("default", "a") in provider._thread_sandboxes
    assert ("default", "b") not in provider._thread_sandboxes
    assert {("default", "a"), ("default", "c"), ("default", "d")} == set(provider._thread_sandboxes.keys())
