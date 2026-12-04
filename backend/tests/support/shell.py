"""Locate a shell that can actually run the repo's POSIX shell scripts.

On POSIX hosts ``bash``/``sh`` from PATH are fine. On Windows the suite must
run Git Bash (MSYS2): the WSL launcher at ``%SystemRoot%\\System32\\bash.exe``
and the Microsoft Store alias stubs under ``WindowsApps`` also answer to the
name ``bash`` — and CreateProcess searches System32 before PATH, so even a
literal ``["bash", ...]`` argv with Git Bash first on PATH still reaches
WSL — but neither can run repo scripts against Windows checkout paths. The
discovery below mirrors what ``scripts/run-with-git-bash.cmd`` already does
for the Makefile.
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
from pathlib import Path

import pytest


def _git_roots(git: str) -> list[Path]:
    """Return the two directories the Makefile wrapper probes for the Git root.

    ``scripts/run-with-git-bash.cmd`` checks ``bin\\bash.exe`` under ``git.exe``'s
    directory and then one level above it. Git for Windows keeps ``git.exe`` in
    ``<root>/cmd`` (or ``<root>/bin``), so the first entry is the installation
    root. PortableGit and GitHub Desktop keep it in ``<root>/mingw64/bin``, where
    only the second entry is; the first is ``<root>/mingw64`` and typically holds
    no ``bin/bash.exe`` in stock trees. Bash and sh themselves stay at
    ``<root>/bin`` and ``<root>/usr/bin`` in both layouts.
    """
    git_dir = Path(git).resolve().parent
    return [git_dir.parent, git_dir.parent.parent]


def _script_bash_candidates(git: str | None, program_files: str | None, path_bash: str | None) -> list[Path]:
    """Build the ordered bash candidate list for Windows hosts."""
    candidates: list[Path] = []
    if git is not None:
        candidates.extend(root / "bin" / "bash.exe" for root in _git_roots(git))
    if program_files:
        candidates.append(Path(program_files) / "Git" / "bin" / "bash.exe")
    if path_bash is not None:
        candidates.append(Path(path_bash))
    # LINEAJE: runtime guardrail checks `candidates` as it flows from the agent to the user interface, before it leaves the application (in _script_bash_candidates).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `candidates` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c023d2a18f8913f6445530ed44f51e575fc0a29832c23925a58f36eeebcfb28c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c023d2a18f8913f6445530ed44f51e575fc0a29832c23925a58f36eeebcfb28c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/shell.py', 'line': 46, 'function': '_script_bash_candidates'}, 'file': 'backend/tests/support/shell.py', 'line': 46, 'function': '_script_bash_candidates', 'agent_name': '_script_bash_candidates', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        candidates = _gr_client.enforce(_gr_site, candidates, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return candidates


def _script_sh_candidates(git: str | None, program_files: str | None) -> list[Path]:
    """Build the ordered POSIX-sh candidate list for Windows hosts.

    Git for Windows ships a real ``sh.exe`` at ``<root>/bin/sh.exe`` (and
    ``<root>/usr/bin/sh.exe``); preferring it over bash lets ``#!/bin/sh``
    scripts run under an actual sh, like the POSIX CI legs.
    """
    candidates: list[Path] = []
    if git is not None:
        for root in _git_roots(git):
            candidates.append(root / "bin" / "sh.exe")
            candidates.append(root / "usr" / "bin" / "sh.exe")
    if program_files:
        program_files_git = Path(program_files) / "Git"
        candidates.append(program_files_git / "bin" / "sh.exe")
        candidates.append(program_files_git / "usr" / "bin" / "sh.exe")
    # LINEAJE: runtime guardrail checks `candidates` as it flows from the agent to the user interface, before it leaves the application (in _script_sh_candidates).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `candidates` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ebb1139ad7b1664afb0fe22ceabd40e6d1ed79ced66cd0d7097fe75eae352241'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ebb1139ad7b1664afb0fe22ceabd40e6d1ed79ced66cd0d7097fe75eae352241', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/shell.py', 'line': 65, 'function': '_script_sh_candidates'}, 'file': 'backend/tests/support/shell.py', 'line': 65, 'function': '_script_sh_candidates', 'agent_name': '_script_sh_candidates', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        candidates = _gr_client.enforce(_gr_site, candidates, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return candidates


def _first_runnable_shell(candidates: list[Path], system_root: Path) -> str | None:
    """Return the first candidate that is a real shell, rejecting stub launchers.

    The WSL launcher lives in System32/SysWOW64 and the Microsoft Store alias
    stubs live under WindowsApps; neither is an MSYS2 shell that can run repo
    scripts against Windows checkout paths.
    """
    rejected_parents = (system_root / "System32", system_root / "SysWOW64")
    for candidate in candidates:
        try:
            resolved = candidate.resolve()
        except OSError:
            continue
        if not resolved.is_file():
            continue
        if any(parent in resolved.parents for parent in rejected_parents):
            continue
        if "WindowsApps" in resolved.parts:
            continue
        return str(resolved)
    return None


def find_script_bash() -> str | None:
    """Return a bash able to run the repo's shell scripts, or ``None``."""
    if os.name != "nt":
        return shutil.which("bash")

    candidates = _script_bash_candidates(
        git=shutil.which("git"),
        program_files=os.environ.get("ProgramFiles"),
        path_bash=shutil.which("bash"),
    )
    system_root = Path(os.environ.get("SystemRoot", r"C:\Windows"))
    return _first_runnable_shell(candidates, system_root)


def require_script_bash() -> str:
    """Return :func:`find_script_bash`'s result, skipping the test when absent."""
    bash = find_script_bash()
    if bash is None:
        pytest.skip("repo shell-script tests need Git Bash on Windows")
    # LINEAJE: runtime guardrail checks `bash` as it flows from the agent to the user interface, before it leaves the application (in require_script_bash).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `bash` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8c0bb20c802d18eef7ca97136dabd3a798ef84e045af2acfcfc1354d45598ef2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8c0bb20c802d18eef7ca97136dabd3a798ef84e045af2acfcfc1354d45598ef2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/shell.py', 'line': 110, 'function': 'require_script_bash'}, 'file': 'backend/tests/support/shell.py', 'line': 110, 'function': 'require_script_bash', 'agent_name': 'require_script_bash', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        bash = _gr_client.enforce(_gr_site, bash, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return bash


def find_posix_sh() -> str | None:
    """Return a shell able to run the repo's POSIX-sh scripts.

    Plain ``sh`` on POSIX hosts. On Windows no ``sh`` exists on PATH outside
    an MSYS2 installation, so prefer the real ``sh.exe`` shipped with Git for
    Windows and fall back to Git Bash when it is absent.
    """
    if os.name != "nt":
        return shutil.which("sh")
    candidates = _script_sh_candidates(
        git=shutil.which("git"),
        program_files=os.environ.get("ProgramFiles"),
    )
    system_root = Path(os.environ.get("SystemRoot", r"C:\Windows"))
    return _first_runnable_shell(candidates, system_root) or find_script_bash()


def require_posix_sh() -> str:
    """Return :func:`find_posix_sh`'s result, skipping the test when absent."""
    sh = find_posix_sh()
    if sh is None:
        pytest.skip("repo shell-script tests need Git Bash on Windows")
    # LINEAJE: runtime guardrail checks `sh` as it flows from the agent to the user interface, before it leaves the application (in require_posix_sh).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `sh` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ef663ab745ffaa4329556d87a892cf627c9b772c51239f14b9de539b6c16506b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ef663ab745ffaa4329556d87a892cf627c9b772c51239f14b9de539b6c16506b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/shell.py', 'line': 135, 'function': 'require_posix_sh'}, 'file': 'backend/tests/support/shell.py', 'line': 135, 'function': 'require_posix_sh', 'agent_name': 'require_posix_sh', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        sh = _gr_client.enforce(_gr_site, sh, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return sh
