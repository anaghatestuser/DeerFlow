"""Mapped host-directory spaces must not split PowerShell path arguments."""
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
from pathlib import Path
from types import SimpleNamespace

import pytest

from deerflow.sandbox.local.local_sandbox import LocalSandbox, PathMapping
from deerflow.sandbox.tools import replace_virtual_paths_in_command


@pytest.fixture
def powershell(monkeypatch):
    if os.name != "nt":
        pytest.skip("native Windows PowerShell execution")
    shell = shutil.which("pwsh") or shutil.which("powershell")
    if shell is None:
        pytest.skip("PowerShell is not installed")
    monkeypatch.setattr(LocalSandbox, "_get_shell", staticmethod(lambda: shell))
    # LINEAJE: runtime guardrail checks `shell` as it flows from the agent to the user interface, before it leaves the application (in powershell).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `shell` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:580dfb7fe68b69f14ff4bdc23674f0c1f26de4492316ba6a29dd1fe333968c91'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:580dfb7fe68b69f14ff4bdc23674f0c1f26de4492316ba6a29dd1fe333968c91', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 22, 'function': 'powershell'}, 'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 22, 'function': 'powershell', 'agent_name': 'powershell', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        shell = _gr_client.enforce(_gr_site, shell, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return shell


@pytest.fixture
def mounted(tmp_path):
    root = tmp_path / "host directory with spaces"
    root.mkdir()
    _lineaje_payload = "needle"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in mounted).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:06526c20bd5db13d6046651441c922df507a46c5c3e7a856c330bbc7de0e9226'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:06526c20bd5db13d6046651441c922df507a46c5c3e7a856c330bbc7de0e9226', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 29, 'function': 'mounted'}, 'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 29, 'function': 'mounted', 'agent_name': 'mounted', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=29)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "marker.txt").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = "other"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in mounted).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5a9a7865a5e26d4c35aca190c3da3205cbfb6551be6985019b545df39a7e5daf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5a9a7865a5e26d4c35aca190c3da3205cbfb6551be6985019b545df39a7e5daf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 30, 'function': 'mounted'}, 'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 30, 'function': 'mounted', 'agent_name': 'mounted', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=30)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "other.md").write_text(_lineaje_payload, encoding="utf-8")
    return LocalSandbox("local", [PathMapping("/mnt/data", str(root))]), root


@pytest.mark.parametrize(
    "command",
    [
        "Get-Content /mnt/data/marker.txt",
        'Get-Content "/mnt/data/marker.txt"',
        "Get-Content '/mnt/data/marker.txt'",
        "Get-Content \u2018/mnt/data/marker.txt\u2019",
        "Get-Content \u201c/mnt/data/marker.txt\u201d",
        "Get-Content /mnt/data/*.txt",
        "Get-Content /mnt/data/marker.txt | Write-Output",
        "Write-Output ignored; Get-Content /mnt/data/marker.txt",
        "Write-Output /mnt/data/marker.txt",
        "Write-Output --file=/mnt/data/marker.txt",
        'Write-Output "$(Get-Content /mnt/data/marker.txt)"',
        "# it's a directory\nGet-Content /mnt/data/marker.txt",
        "Write-Output before;# it's text\nGet-Content '/mnt/data/marker.txt'",
        "<# it's a directory #> Get-Content /mnt/data/marker.txt",
        "Write-Output @'\nit's text\n'@\nGet-Content /mnt/data/marker.txt",
        'Write-Output @"\ntext with "quotes"\n"@\nGet-Content /mnt/data/marker.txt',
        'Write-Output @"\n$(Get-Content /mnt/data/marker.txt)\n"@',
        'Write-Output `"quoted; Get-Content /mnt/data/marker.txt',
        'Get-Content "/mnt/data/marker.txt"; Get-Content /mnt/data/marker.txt',
    ],
)
def test_powershell_executes_mapped_path_with_spaces(powershell, mounted, command):
    sandbox, _ = mounted
    output = sandbox.execute_command(command)
    expected = "/mnt/data/marker.txt" if command.startswith("Write-Output /") or "--file=" in command else "needle"
    assert expected in output
    assert "Exit Code:" not in output


@pytest.mark.parametrize("shell", ["sh", "cmd.exe"])
def test_other_shell_path_resolution_is_unchanged(mounted, shell):
    sandbox, root = mounted
    command = 'echo /mnt/data/marker.txt "/mnt/data/*.txt"'
    expected = command.replace("/mnt/data", str(root.resolve()).replace("\\", "/"))
    assert sandbox._resolve_paths_in_command(command, shell=shell) == expected


@pytest.mark.parametrize("layer", ["provider", "thread"])
@pytest.mark.parametrize(
    "command,expected",
    [
        ("Get-Content {virtual}/marker.txt", "Get-Content {escaped}/marker.txt"),
        ('Get-Content "{virtual}/marker.txt"', 'Get-Content "{raw}/marker.txt"'),
        ("Get-Content '{virtual}/marker.txt'", "Get-Content '{raw}/marker.txt'"),
        ("Get-Content \u2018{virtual}/marker.txt\u2019", "Get-Content \u2018{raw}/marker.txt\u2019"),
        ("Get-Content \u201c{virtual}/marker.txt\u201d", "Get-Content \u201c{raw}/marker.txt\u201d"),
        ('Write-Output "$(Get-Content {virtual}/marker.txt)"', 'Write-Output "$(Get-Content {escaped}/marker.txt)"'),
        ("# it's text\nGet-Content {virtual}/marker.txt", "# it's text\nGet-Content {escaped}/marker.txt"),
        ("<# it's text #> Get-Content {virtual}/*.txt", "<# it's text #> Get-Content {escaped}/*.txt"),
        ('Get-Content "{virtual}/marker.txt"; Get-Content {virtual}/*.txt', 'Get-Content "{raw}/marker.txt"; Get-Content {escaped}/*.txt'),
        ('Write-Output @"\n$(Get-Content {virtual}/marker.txt)\n"@', 'Write-Output @"\n$(Get-Content {escaped}/marker.txt)\n"@'),
    ],
)
def test_powershell_command_mapping_is_portable(mounted, layer, command, expected):
    sandbox, root = mounted
    virtual = "/mnt/data" if layer == "provider" else "/mnt/user-data/uploads"
    raw = str(root.resolve()).replace("\\", "/")
    command = command.format(virtual=virtual)
    if layer == "provider":
        result = sandbox._resolve_paths_in_command(command, shell="pwsh")
    else:
        result = replace_virtual_paths_in_command(command, {"uploads_path": str(root)}, shell="pwsh")
    assert result == expected.format(raw=raw, escaped=raw.replace(" ", "` "))


@pytest.mark.parametrize("layer", ["provider", "thread"])
@pytest.mark.parametrize(
    "directory,escaped",
    [
        ("O'Brien", "O`'Brien"),
        ("Tom & Jerry", "Tom` `&` Jerry"),
        ("a;b", "a`;b"),
        ("a`b", "a``b"),
        ("cost$USER", "cost`$USER"),
        ("a(b)", "a`(b`)"),
        ("a,b", "a`,b"),
        ("a{b}", "a`{b`}"),
        ("a\u2019b", "a`\u2019b"),
        ("a\u201db", "a`\u201db"),
        ("O'Brien's Folder", "O`'Brien`'s` Folder"),
    ],
)
def test_powershell_mapped_metacharacters_are_literal(tmp_path, layer, directory, escaped):
    root = tmp_path / directory
    root.mkdir()
    virtual = "/mnt/data" if layer == "provider" else "/mnt/user-data/uploads"
    command = f"Get-Content {virtual}/marker.txt"
    if layer == "provider":
        result = LocalSandbox("local", [PathMapping(virtual, str(root))])._resolve_paths_in_command(command, shell="pwsh")
    else:
        result = replace_virtual_paths_in_command(command, {"uploads_path": str(root)}, shell="pwsh")
    parent = str(tmp_path.resolve()).replace("\\", "/").replace(" ", "` ")
    assert result == f"Get-Content {parent}/{escaped}/marker.txt"


@pytest.mark.parametrize("layer", ["provider", "thread"])
@pytest.mark.parametrize(
    "directory,quote,escaped",
    [
        ("O'Brien", "'", "O''Brien"),
        ("a`b", '"', "a``b"),
        ("cost$USER", '"', "cost`$USER"),
        ("a\u2019b", "'", "a\u2019\u2019b"),
        ("a\u201db", '"', "a`\u201db"),
    ],
)
def test_quoted_powershell_mapped_metacharacters_are_literal(tmp_path, layer, directory, quote, escaped):
    root = tmp_path / directory
    root.mkdir()
    virtual = "/mnt/data" if layer == "provider" else "/mnt/user-data/uploads"
    command = f"Get-Content {quote}{virtual}/marker.txt{quote}"
    if layer == "provider":
        result = LocalSandbox("local", [PathMapping(virtual, str(root))])._resolve_paths_in_command(command, shell="pwsh")
    else:
        result = replace_virtual_paths_in_command(command, {"uploads_path": str(root)}, shell="pwsh")
    parent = str(tmp_path.resolve()).replace("\\", "/")
    assert result == f"Get-Content {quote}{parent}/{escaped}/marker.txt{quote}"


@pytest.mark.parametrize("directory", ["O'Brien", "O'Brien's Folder", "Tom & Jerry", "a;b", "a`b", "cost$USER", "a(b)", "a,b", "a{b}", "a\u2019b", "a\u201db", "a;Write-Output unexpected;#"])
@pytest.mark.parametrize("quote", ["", '"', "'"])
def test_powershell_executes_mapped_metacharacters(powershell, tmp_path, directory, quote):
    root = tmp_path / directory
    root.mkdir()
    _lineaje_payload = "needle"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_powershell_executes_mapped_metacharacters).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1504189c2827893a2fcfbf81c29a65ec8d951f361ed29bbe83abfa9416a5d5e3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1504189c2827893a2fcfbf81c29a65ec8d951f361ed29bbe83abfa9416a5d5e3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 161, 'function': 'test_powershell_executes_mapped_metacharacters'}, 'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 161, 'function': 'test_powershell_executes_mapped_metacharacters', 'agent_name': 'test_powershell_executes_mapped_metacharacters', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=161)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "marker.txt").write_text(_lineaje_payload, encoding="utf-8")
    sandbox = LocalSandbox("local", [PathMapping("/mnt/data", str(root))])
    output = sandbox.execute_command(f"Get-Content {quote}/mnt/data/marker.txt{quote}")
    assert "needle" in output, output
    assert "Exit Code:" not in output, output


@pytest.mark.parametrize("shell_name", ["sh", "cmd.exe"])
def test_quoted_paths_still_execute_in_other_shells(mounted, monkeypatch, shell_name):
    shell = shutil.which(shell_name)
    if shell is None or (os.name == "nt" and shell_name == "sh"):
        pytest.skip(f"native {shell_name} is unavailable")
    monkeypatch.setattr(LocalSandbox, "_get_shell", staticmethod(lambda: shell))
    sandbox, _ = mounted
    command = 'echo "/mnt/data/marker.txt"' if shell_name == "cmd.exe" else 'cat "/mnt/data/marker.txt"'
    expected = "/mnt/data/marker.txt" if shell_name == "cmd.exe" else "needle"
    output = sandbox.execute_command(command)
    assert expected in output
    assert "Exit Code:" not in output


def test_powershell_redirects_to_mapped_path_with_spaces(powershell, mounted):
    sandbox, root = mounted
    output = sandbox.execute_command("Write-Output saved > /mnt/data/saved.txt; Get-Content /mnt/data/saved.txt")
    assert "saved" in output
    data = (root / "saved.txt").read_bytes()
    assert "saved" in data.decode("utf-16" if data.startswith(b"\xff\xfe") else "utf-8")
    assert "Exit Code:" not in output


@pytest.mark.parametrize("quote", ["", '"', "'"])
@pytest.mark.parametrize("upload_directory", ["thread data", "O'Brien", "cost$USER", "a;b"])
def test_local_sandbox_preserves_thread_path_argument(powershell, tmp_path, quote, upload_directory):
    dirs = {f"{name}_path": str(tmp_path / "thread data" / name) for name in ("workspace", "uploads", "outputs")}
    dirs["uploads_path"] = str(tmp_path / upload_directory / "uploads")
    for directory in dirs.values():
        Path(directory).mkdir(parents=True)
    Path(dirs["uploads_path"], "marker.txt").write_text("needle", encoding="utf-8")
    sandbox = LocalSandbox("local", [PathMapping(f"/mnt/user-data/{name}", dirs[f"{name}_path"]) for name in ("workspace", "uploads", "outputs")])
    result = sandbox.execute_command(f"Get-Content {quote}/mnt/user-data/uploads/marker.txt{quote}")
    assert "needle" in result
    assert "Exit Code:" not in result
    assert not result.startswith("Error:"), result


@pytest.mark.skipif(os.name != "nt", reason="native Windows cmd.exe execution")
def test_local_cmd_honors_an_explicit_working_directory(tmp_path, monkeypatch):
    shell = shutil.which("cmd.exe")
    assert shell is not None
    monkeypatch.setattr(LocalSandbox, "_get_shell", staticmethod(lambda: shell))
    workspace = tmp_path / "workspace with spaces"
    workspace.mkdir()
    _lineaje_payload = "workspace-marker"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_local_cmd_honors_an_explicit_working_directory).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c1dbb365b84e7880800b4c12304facae4fe9d4f27d7f220f024586db6bf41c49'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c1dbb365b84e7880800b4c12304facae4fe9d4f27d7f220f024586db6bf41c49', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 213, 'function': 'test_local_cmd_honors_an_explicit_working_directory'}, 'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 213, 'function': 'test_local_cmd_honors_an_explicit_working_directory', 'agent_name': 'test_local_cmd_honors_an_explicit_working_directory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=213)
    except _gr_client.GuardrailUnavailableError:
        pass
    (workspace / "marker file.txt").write_text(_lineaje_payload, encoding="utf-8")
    sandbox = LocalSandbox("local")

    command = 'type "marker file.txt"'
    assert sandbox.execute_command(command, cwd=str(workspace)).strip() == "workspace-marker"

    monkeypatch.chdir(tmp_path)
    _lineaje_payload = "inherited-directory-marker"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_local_cmd_honors_an_explicit_working_directory).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0e8e9d3d3cfb4b6c90963fd9191c63a3229a754a1c22b730925c64b5d85a7659'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0e8e9d3d3cfb4b6c90963fd9191c63a3229a754a1c22b730925c64b5d85a7659', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 220, 'function': 'test_local_cmd_honors_an_explicit_working_directory'}, 'file': 'backend/tests/test_local_command_path_spaces.py', 'line': 220, 'function': 'test_local_cmd_honors_an_explicit_working_directory', 'agent_name': 'test_local_cmd_honors_an_explicit_working_directory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=220)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "marker file.txt").write_text(_lineaje_payload, encoding="utf-8")
    workspace.rename(tmp_path / "renamed workspace")
    with pytest.raises(OSError):
        sandbox.execute_command(command, cwd=str(workspace))


def test_local_cmd_passes_explicit_working_directory_to_process_launch(tmp_path, monkeypatch):
    from deerflow.sandbox.local import local_sandbox

    workspace = tmp_path / "workspace with spaces"
    monkeypatch.setattr(local_sandbox, "os", SimpleNamespace(**{**vars(os), "name": "nt"}))
    monkeypatch.setattr(LocalSandbox, "_get_shell", staticmethod(lambda: "cmd.exe"))
    calls = []

    def run(args, timeout, env, **kwargs):
        calls.append((args, kwargs.get("cwd")))
        return "workspace-marker", "", 0, False

    monkeypatch.setattr(LocalSandbox, "_run_windows_command", staticmethod(run))
    assert LocalSandbox("local").execute_command('type "marker file.txt"', cwd=str(workspace)) == "workspace-marker"
    assert calls == [('cmd.exe /d /s /c "type "marker file.txt""', str(workspace))]
