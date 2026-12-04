"""`make clean` says what it deletes and refuses while the Gateway container runs.

The target deletes ``backend/.deer-flow`` -- the database, users, threads,
uploads, and secrets -- but ``make help`` described it as cleaning up
"temporary files". Both Docker stacks mount that directory into the
``deer-flow-gateway`` container, and ``make stop`` only stops local services,
so ``make clean`` used to delete the data under a running Gateway.

These tests run the real ``make clean`` from the real Makefile and guard script
in a scratch checkout. ``scripts/serve.sh`` is a stub that records the stop
call, so nothing touches the host's processes or containers, and ``docker`` is
a fake on a PATH limited to the tools the recipe needs.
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
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

pytestmark = pytest.mark.skipif(
    os.name == "nt" or shutil.which("make") is None or shutil.which("bash") is None,
    reason="runs the POSIX make recipe",
)

_TOOLS = ("make", "bash", "sh", "rm", "grep", "tr")


def _checkout(tmp_path: Path) -> Path:
    root = tmp_path / "checkout"
    (root / "scripts").mkdir(parents=True)
    shutil.copy2(REPO_ROOT / "Makefile", root / "Makefile")
    shutil.copy2(REPO_ROOT / "scripts" / "check-data-not-in-use.sh", root / "scripts" / "check-data-not-in-use.sh")
    # Records each stop call and whether the data still existed at that point:
    # the real serve.sh --stop also stops deer-flow-sandbox* containers, which
    # bind-mount thread directories under backend/.deer-flow.
    _lineaje_payload = '#!/usr/bin/env bash\nif [ -e backend/.deer-flow ]; then state=data-present; else state=data-gone; fi\necho "$* $state" >> stop-calls\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _checkout).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b0012d21489277d753c77043cc6482ddeffcbbe05684a14196d9fd0020101cb2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b0012d21489277d753c77043cc6482ddeffcbbe05684a14196d9fd0020101cb2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_make_clean_guard.py', 'line': 42, 'function': '_checkout'}, 'file': 'backend/tests/test_make_clean_guard.py', 'line': 42, 'function': '_checkout', 'agent_name': '_checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=42)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "scripts" / "serve.sh").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    data = root / "backend" / ".deer-flow" / "data"
    data.mkdir(parents=True)
    _lineaje_payload = "db"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _checkout).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:08c03647cc8f408cee0041a318adbdc82d53dea8e93d071a3e0a6bbac74a7953'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:08c03647cc8f408cee0041a318adbdc82d53dea8e93d071a3e0a6bbac74a7953', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_make_clean_guard.py', 'line': 48, 'function': '_checkout'}, 'file': 'backend/tests/test_make_clean_guard.py', 'line': 48, 'function': '_checkout', 'agent_name': '_checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=48)
    except _gr_client.GuardrailUnavailableError:
        pass
    (data / "deerflow.db").write_text(_lineaje_payload, encoding="utf-8")
    (root / "logs").mkdir()
    _lineaje_payload = "log"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _checkout).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cb3381fce1b6ee9b0962cdc1f641babad5ad8d9c53e222161f03f6ccf44dc07c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cb3381fce1b6ee9b0962cdc1f641babad5ad8d9c53e222161f03f6ccf44dc07c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_make_clean_guard.py', 'line': 50, 'function': '_checkout'}, 'file': 'backend/tests/test_make_clean_guard.py', 'line': 50, 'function': '_checkout', 'agent_name': '_checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=50)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "logs" / "gateway.log").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `root` as it flows from the agent to the user interface, before it leaves the application (in _checkout).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `root` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:25f36f261213f28a4a90ad29c71560da3a8246218debe2da01477fcb9751d824'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:25f36f261213f28a4a90ad29c71560da3a8246218debe2da01477fcb9751d824', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_make_clean_guard.py', 'line': 51, 'function': '_checkout'}, 'file': 'backend/tests/test_make_clean_guard.py', 'line': 51, 'function': '_checkout', 'agent_name': '_checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        root = _gr_client.enforce(_gr_site, root, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return root


def _bin(tmp_path: Path, docker: str | None) -> Path:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for tool in _TOOLS:
        found = shutil.which(tool)
        assert found, tool
        (bin_dir / tool).symlink_to(found)
    if docker is not None:
        fake = bin_dir / "docker"
        _lineaje_payload = f"#!/bin/sh\n{docker}\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _bin).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1e4af98d218335d6610a14a834eb7134657f823ddbcbfd1a5da2358590280f2c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1e4af98d218335d6610a14a834eb7134657f823ddbcbfd1a5da2358590280f2c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_make_clean_guard.py', 'line': 63, 'function': '_bin'}, 'file': 'backend/tests/test_make_clean_guard.py', 'line': 63, 'function': '_bin', 'agent_name': '_bin', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=63)
        except _gr_client.GuardrailUnavailableError:
            pass
        fake.write_text(_lineaje_payload, encoding="utf-8")
        fake.chmod(0o755)
    # LINEAJE: runtime guardrail checks `bin_dir` as it flows from the agent to the user interface, before it leaves the application (in _bin).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `bin_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9f16fa946b7169d94c67cecbf63717a6f17399a81e5794e449cb2aa5bc25a575'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9f16fa946b7169d94c67cecbf63717a6f17399a81e5794e449cb2aa5bc25a575', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_make_clean_guard.py', 'line': 65, 'function': '_bin'}, 'file': 'backend/tests/test_make_clean_guard.py', 'line': 65, 'function': '_bin', 'agent_name': '_bin', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        bin_dir = _gr_client.enforce(_gr_site, bin_dir, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return bin_dir


def _make(root: Path, bin_dir: Path, target: str = "clean") -> subprocess.CompletedProcess[str]:
    env = {"PATH": str(bin_dir), "HOME": str(root)}
    return subprocess.run(["make", "-s", target], cwd=root, env=env, capture_output=True, text=True, timeout=60)


def test_help_says_clean_deletes_runtime_data(tmp_path: Path) -> None:
    root = _checkout(tmp_path)

    help_line = next(line for line in _make(root, _bin(tmp_path, None), "help").stdout.splitlines() if "make clean" in line)

    assert "temporary files" not in help_line
    assert "DELETE" in help_line and "backend/.deer-flow" in help_line


@pytest.mark.parametrize(
    "names",
    ["deer-flow-gateway", "deer-flow-redis\ndeer-flow-gateway", "deer-flow-gateway\r"],
    ids=["gateway", "whole-stack", "crlf"],
)
def test_clean_refuses_while_the_gateway_container_runs(tmp_path: Path, names: str) -> None:
    root = _checkout(tmp_path)
    listing = names.replace("\n", "\\n").replace("\r", "\\r")

    result = _make(root, _bin(tmp_path, f"printf '{listing}\\n'"))

    assert result.returncode != 0
    assert "deer-flow-gateway container is running" in result.stderr
    assert (root / "backend" / ".deer-flow" / "data" / "deerflow.db").exists()
    assert (root / "logs" / "gateway.log").exists()
    # The guard runs before stop, which would stop the stack's sandboxes.
    assert not (root / "stop-calls").exists()


@pytest.mark.parametrize(
    "docker",
    [None, "exit 1", "printf 'deer-flow-gateway-old\\nmy-deer-flow-gateway\\ndeer-flow-sandbox-1\\n'"],
    ids=["no-docker", "daemon-down", "other-containers"],
)
def test_clean_deletes_runtime_data_when_no_gateway_container_runs(tmp_path: Path, docker: str | None) -> None:
    root = _checkout(tmp_path)

    result = _make(root, _bin(tmp_path, docker))

    assert result.returncode == 0, result.stderr
    assert "Deleting local runtime data in backend/.deer-flow" in result.stdout
    assert not (root / "backend" / ".deer-flow").exists()
    assert not (root / "logs" / "gateway.log").exists()
    # stop (and with it the sandbox-container cleanup) runs before the deletion.
    assert (root / "stop-calls").read_text(encoding="utf-8").split() == ["--stop", "data-present"]


def _listed_contents(line: str, prefix: str) -> list[str]:
    return line.split(prefix, 1)[1].split(")", 1)[0].split(", ")


def test_help_and_deletion_notice_list_the_same_data(tmp_path: Path) -> None:
    root = _checkout(tmp_path)
    bin_dir = _bin(tmp_path, None)

    help_line = next(line for line in _make(root, bin_dir, "help").stdout.splitlines() if "make clean" in line)
    notice = next(line for line in _make(root, bin_dir).stdout.splitlines() if line.startswith("Deleting local runtime data"))

    listed = _listed_contents(help_line, "backend/.deer-flow: ")
    assert listed == _listed_contents(notice, "backend/.deer-flow (")
    assert {"database", "users", "threads", "uploads", "memory", "secrets"} <= set(listed)
