"""Tests for the Lark CLI sandbox credential broker (Pattern B, issue #4338)."""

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


import base64
import json
import logging
import os
import re
import subprocess
import sys
import textwrap
import time
import urllib.request
from http.client import HTTPConnection
from pathlib import Path

import pytest

from deerflow.integrations import lark_broker
from deerflow.integrations.lark_broker import BrokerConfig, run_lark_cli, serve

# Several tests execute the broker's POSIX artifacts directly: the fake
# ``lark-cli`` binary, the shim, and the launcher are ``#!`` scripts (the real
# ones target POSIX sandbox images), and Windows CreateProcess cannot execute a
# shebang script (WinError 193 / ENOEXEC). CI runs on Linux and keeps the
# coverage; Windows dev hosts skip these instead of hard-failing.
_skip_windows = pytest.mark.skipif(
    os.name == "nt",
    reason="spawns '#!' scripts (fake lark-cli / shim / launcher) that only a POSIX host can execute",
)


def _fake_lark_cli(tmp_path: Path) -> str:
    """A stub 'lark-cli' that echoes argv, stdin, and the credential env.

    Lets tests assert argv fidelity, stdin round-trip, and that the broker (not
    the caller) controls LARKSUITE_CLI_CONFIG_DIR / DATA_DIR.
    """
    script = tmp_path / "fake-lark-cli"
    _lineaje_payload = (textwrap.dedent(
            """\
            #!/usr/bin/env python3
            import json, os, sys
            sys.stderr.write("ERR:" + " ".join(sys.argv[1:]) + "\\n")
            print(json.dumps({
                "argv": sys.argv[1:],
                "stdin": sys.stdin.read(),
                "config_dir": os.environ.get("LARKSUITE_CLI_CONFIG_DIR"),
                "data_dir": os.environ.get("LARKSUITE_CLI_DATA_DIR"),
            }))
            sys.exit(7 if "--boom" in sys.argv else 0)
            """
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _fake_lark_cli).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6d6aca6317acb446dab27100742ca12daea82eff50f1c5262b8cf54fc5d576e6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6d6aca6317acb446dab27100742ca12daea82eff50f1c5262b8cf54fc5d576e6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 41, 'function': '_fake_lark_cli'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 41, 'function': '_fake_lark_cli', 'agent_name': '_fake_lark_cli', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=41)
    except _gr_client.GuardrailUnavailableError:
        pass
    script.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    script.chmod(0o755)
    return str(script)


def _config(tmp_path: Path, port: int = 0) -> BrokerConfig:
    return BrokerConfig(
        lark_cli_path=_fake_lark_cli(tmp_path),
        config_dir="/broker/only/config",
        data_dir="/broker/only/data",
        port=port,
    )


# ── run_lark_cli (in-process, no server) ───────────────────────────────────


@_skip_windows
def test_run_lark_cli_forwards_argv_stdin_and_credential_env(tmp_path: Path) -> None:
    config = _config(tmp_path)
    result = run_lark_cli(config, ["auth", "status", "--json"], b"piped-input")

    assert result.exit_code == 0
    payload = json.loads(result.stdout.decode())
    assert payload["argv"] == ["auth", "status", "--json"]
    assert payload["stdin"] == "piped-input"
    # The broker, not the caller, owns the credential paths.
    assert payload["config_dir"] == "/broker/only/config"
    assert payload["data_dir"] == "/broker/only/data"
    assert result.stderr == b"ERR:auth status --json\n"


@_skip_windows
def test_run_lark_cli_propagates_exit_code(tmp_path: Path) -> None:
    result = run_lark_cli(_config(tmp_path), ["do", "--boom"], b"")
    assert result.exit_code == 7


@_skip_windows
def test_run_lark_cli_never_shell_interprets_args(tmp_path: Path) -> None:
    # A shell metacharacter must reach the binary as one literal arg, not run a
    # second command (shell=False, argv list).
    result = run_lark_cli(_config(tmp_path), ["value; touch /tmp/pwned"], b"")
    payload = json.loads(result.stdout.decode())
    assert payload["argv"] == ["value; touch /tmp/pwned"]
    assert not Path("/tmp/pwned").exists()


def test_run_lark_cli_missing_binary_returns_127(tmp_path: Path) -> None:
    config = BrokerConfig(lark_cli_path=str(tmp_path / "nope"), config_dir="c", data_dir="d")
    result = run_lark_cli(config, ["x"], b"")
    assert result.exit_code == 127


# ── HTTP server ────────────────────────────────────────────────────────────


@pytest.fixture
def broker_server(tmp_path: Path):
    server = serve(_config(tmp_path, port=0))
    import threading

    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[0], server.server_address[1]
    try:
        yield host, port
    finally:
        server.shutdown()
        thread.join(timeout=5)


def _post_exec(host: str, port: int, body: dict) -> tuple[int, dict]:
    conn = HTTPConnection(host, port, timeout=10)
    # LINEAJE: runtime guardrail checks `body` as it flows from the agent to an external endpoint, before it leaves the application (in _post_exec).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `body` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e8f69ea89a8281b9b3bb5fff12a2880437f84d5345f727a551ca45b9f7daea5b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8f69ea89a8281b9b3bb5fff12a2880437f84d5345f727a551ca45b9f7daea5b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 131, 'function': '_post_exec'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 131, 'function': '_post_exec', 'agent_name': '_post_exec', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        body = _gr_client.enforce(_gr_site, body, content_type='application/json', variable_name='body', source_file=__file__, before_line=131)
    except _gr_client.GuardrailUnavailableError:
        pass
    data = json.dumps(body).encode()
    conn.request("POST", "/v1/exec", body=data, headers={"Content-Type": "application/json"})
    resp = conn.getresponse()
    parsed = json.loads(resp.read().decode())
    conn.close()
    return resp.status, parsed


@_skip_windows
def test_exec_endpoint_round_trips(broker_server) -> None:
    host, port = broker_server
    status, body = _post_exec(host, port, {"args": ["ping"], "stdin_b64": base64.b64encode(b"hi").decode()})
    assert status == 200
    assert body["exit_code"] == 0
    payload = json.loads(base64.b64decode(body["stdout_b64"]).decode())
    assert payload["argv"] == ["ping"]
    assert payload["stdin"] == "hi"


def test_exec_endpoint_logs_each_call(broker_server, caplog, monkeypatch) -> None:
    """The HTTP log contract does not depend on a POSIX CLI executable."""
    monkeypatch.setattr(lark_broker, "run_lark_cli", lambda *_args: lark_broker.ExecResult(0, b"", b"", False))
    host, port = broker_server
    with caplog.at_level(logging.INFO, logger=lark_broker.__name__):
        status, _ = _post_exec(host, port, {"args": ["ping"]})
    assert status == 200
    messages = [record.getMessage() for record in caplog.records]
    assert any(re.search(r"lark-cli exec argc=1 exit=0 in \d+\.\d+s", message) for message in messages)


def test_exec_endpoint_logs_never_include_argument_values(broker_server, caplog, monkeypatch) -> None:
    """Neither short secrets nor document bodies may enter server-side logs."""
    received = []

    def run_cli(_config, args, stdin):
        received.append((args, stdin))
        return lark_broker.ExecResult(0, b"", b"", False)

    monkeypatch.setattr(lark_broker, "run_lark_cli", run_cli)
    host, port = broker_server
    long_arg = "x" * 500
    args = ["im", "+messages-send", "--content", "synthetic-private-body", "--token=SYNTHETIC_SECRET", long_arg]
    with caplog.at_level(logging.INFO, logger=lark_broker.__name__):
        status, _ = _post_exec(host, port, {"args": args})
    assert status == 200
    assert received == [(args, b"")]
    messages = [record.getMessage() for record in caplog.records if "lark-cli exec" in record.getMessage()]
    assert messages
    assert "argc=6" in messages[0]
    assert "synthetic-private-body" not in messages[0]
    assert "SYNTHETIC_SECRET" not in messages[0]
    assert "x" * 200 not in messages[0]


@_skip_windows
def test_exec_endpoint_ignores_client_supplied_credential_paths(broker_server) -> None:
    host, port = broker_server
    # Even if a malicious client tries to smuggle env-like args, the broker sets
    # the credential dirs itself; the stub reports the broker-owned values.
    status, body = _post_exec(host, port, {"args": ["whoami"]})
    assert status == 200
    payload = json.loads(base64.b64decode(body["stdout_b64"]).decode())
    assert payload["config_dir"] == "/broker/only/config"
    assert payload["data_dir"] == "/broker/only/data"


def test_exec_endpoint_rejects_invalid_body(broker_server) -> None:
    host, port = broker_server
    status, body = _post_exec(host, port, {"args": "not-a-list"})
    assert status == 400


def test_health_endpoint(broker_server) -> None:
    host, port = broker_server
    with urllib.request.urlopen(f"http://{host}:{port}/v1/health", timeout=5) as resp:
        assert json.loads(resp.read().decode())["ok"] is True


def test_exec_endpoint_returns_500_json_on_unexpected_error(broker_server, monkeypatch) -> None:
    """An unexpected exec error must return a structured 500, not close the
    connection with no body (which the shim would see as an opaque transport
    failure)."""
    host, port = broker_server

    def _boom(*_args, **_kwargs):
        raise PermissionError("simulated exec failure")

    monkeypatch.setattr(lark_broker, "run_lark_cli", _boom)
    status, body = _post_exec(host, port, {"args": ["auth", "status"]})
    assert status == 500
    assert body["error"]


# ── Shim script ─────────────────────────────────────────────────────────────


@_skip_windows
def test_shim_forwards_and_replays_exit_code(broker_server, tmp_path: Path) -> None:
    host, port = broker_server
    shim = tmp_path / "lark-cli"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_forwards_and_replays_exit_code).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c8730fa1ec1ddf2b6a6f86e6f7b534023f0faf7c49eba7a401ec4df42c0c29d5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c8730fa1ec1ddf2b6a6f86e6f7b534023f0faf7c49eba7a401ec4df42c0c29d5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 231, 'function': 'test_shim_forwards_and_replays_exit_code'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 231, 'function': 'test_shim_forwards_and_replays_exit_code', 'agent_name': 'test_shim_forwards_and_replays_exit_code', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=231)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    shim.chmod(0o755)

    # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_forwards_and_replays_exit_code).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6af82a120d934bfa5452757e555772a2acaf1447a1c58425daa5dc360393bcff'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6af82a120d934bfa5452757e555772a2acaf1447a1c58425daa5dc360393bcff', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 234, 'function': 'test_shim_forwards_and_replays_exit_code'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 234, 'function': 'test_shim_forwards_and_replays_exit_code', 'agent_name': 'test_shim_forwards_and_replays_exit_code', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=234)
    except _gr_client.GuardrailUnavailableError:
        pass
    completed = subprocess.run(
        [sys.executable, str(shim), "do", "--boom"],
        input=b"",
        capture_output=True,
        env={**os.environ, lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}"},
        timeout=30,
    )
    assert completed.returncode == 7
    assert b"ERR:do --boom" in completed.stderr


def test_shim_fails_loudly_when_broker_unreachable(tmp_path: Path) -> None:
    shim = tmp_path / "lark-cli"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_fails_loudly_when_broker_unreachable).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:237f71a2bd09b50d9f19ed5f67c13ee9bfe80cc91f479e3d90a742f51175d586'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:237f71a2bd09b50d9f19ed5f67c13ee9bfe80cc91f479e3d90a742f51175d586', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 247, 'function': 'test_shim_fails_loudly_when_broker_unreachable'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 247, 'function': 'test_shim_fails_loudly_when_broker_unreachable', 'agent_name': 'test_shim_fails_loudly_when_broker_unreachable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=247)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    shim.chmod(0o755)
    # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_fails_loudly_when_broker_unreachable).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f382d9aa897ef9c9e13bd8740408672d7a89f92a824b7f110890ffaeb8ec0172'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f382d9aa897ef9c9e13bd8740408672d7a89f92a824b7f110890ffaeb8ec0172', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 249, 'function': 'test_shim_fails_loudly_when_broker_unreachable'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 249, 'function': 'test_shim_fails_loudly_when_broker_unreachable', 'agent_name': 'test_shim_fails_loudly_when_broker_unreachable', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=249)
    except _gr_client.GuardrailUnavailableError:
        pass
    completed = subprocess.run(
        [sys.executable, str(shim), "auth", "status"],
        input=b"",
        capture_output=True,
        # Nothing is listening here.
        env={**os.environ, lark_broker.LARK_BROKER_URL_ENV: "http://127.0.0.1:1"},
        timeout=30,
    )
    assert completed.returncode != 0
    assert b"broker unreachable" in completed.stderr


@_skip_windows
def test_shim_terminal_stdin_needs_no_command_wrapper(broker_server, tmp_path: Path) -> None:
    """The legacy AIO shell is a PTY, which the shim already treats as no input."""
    import pty

    host, port = broker_server
    shim = tmp_path / "lark-cli-shim.py"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_terminal_stdin_needs_no_command_wrapper).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:324b6dc7a02d0821e60a2207c81150a76b1956c7081e4c221068ff9c2c35c5e2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:324b6dc7a02d0821e60a2207c81150a76b1956c7081e4c221068ff9c2c35c5e2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 268, 'function': 'test_shim_terminal_stdin_needs_no_command_wrapper'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 268, 'function': 'test_shim_terminal_stdin_needs_no_command_wrapper', 'agent_name': 'test_shim_terminal_stdin_needs_no_command_wrapper', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=268)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    master, slave = pty.openpty()
    try:
        # Keep the terminal open throughout execution: there is no EOF to read.
        # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_terminal_stdin_needs_no_command_wrapper).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:377791e221d01076795e4b2a66c5216d14313512b18747d6df1807c9ef5ebb87'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:377791e221d01076795e4b2a66c5216d14313512b18747d6df1807c9ef5ebb87', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 272, 'function': 'test_shim_terminal_stdin_needs_no_command_wrapper'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 272, 'function': 'test_shim_terminal_stdin_needs_no_command_wrapper', 'agent_name': 'test_shim_terminal_stdin_needs_no_command_wrapper', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=272)
        except _gr_client.GuardrailUnavailableError:
            pass
        completed = subprocess.run(
            [sys.executable, str(shim), "auth", "status"],
            stdin=slave,
            capture_output=True,
            env={**os.environ, lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}"},
            timeout=5,
        )
    finally:
        os.close(slave)
        os.close(master)
    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout)["stdin"] == ""


@_skip_windows
def test_shim_open_pipe_stdin_fails_without_executing(broker_server, tmp_path: Path, monkeypatch) -> None:
    """An open pipe could be a delayed producer; never execute with guessed input."""
    executions = []
    monkeypatch.setattr(lark_broker, "run_lark_cli", lambda *args: executions.append(args) or lark_broker.ExecResult(0, b"", b"", False))
    host, port = broker_server
    shim = tmp_path / "lark-cli"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_open_pipe_stdin_fails_without_executing).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2406a31435507bec12320de003f85049c503d3a0b0b2e8e95ffa63a2ae8656b6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2406a31435507bec12320de003f85049c503d3a0b0b2e8e95ffa63a2ae8656b6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 293, 'function': 'test_shim_open_pipe_stdin_fails_without_executing'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 293, 'function': 'test_shim_open_pipe_stdin_fails_without_executing', 'agent_name': 'test_shim_open_pipe_stdin_fails_without_executing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=293)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    shim.chmod(0o755)

    # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_open_pipe_stdin_fails_without_executing).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:db6fdd1b5eeb02e0a58d8db8abb1d47db1066c90f67c6f96466e54658e810021'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:db6fdd1b5eeb02e0a58d8db8abb1d47db1066c90f67c6f96466e54658e810021', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 296, 'function': 'test_shim_open_pipe_stdin_fails_without_executing'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 296, 'function': 'test_shim_open_pipe_stdin_fails_without_executing', 'agent_name': 'test_shim_open_pipe_stdin_fails_without_executing', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=296)
    except _gr_client.GuardrailUnavailableError:
        pass
    proc = subprocess.Popen(
        [sys.executable, str(shim), "auth", "status"],
        stdin=subprocess.PIPE,  # held open by the parent, never written: no EOF ever arrives
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={
            **os.environ,
            lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}",
            "DEERFLOW_LARK_BROKER_STDIN_GRACE_SECONDS": "0.2",
        },
    )
    try:
        # Do not use communicate(): it would close stdin and mask the bug.
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        pytest.fail("shim blocked waiting for EOF on a session-held stdin pipe")
    stdout = proc.stdout.read()
    stderr = proc.stderr.read()
    proc.stdin.close()
    assert proc.returncode == 124, stderr
    assert stdout == b""
    assert b"stdin" in stderr and b"EOF" in stderr
    assert executions == []


@_skip_windows
def test_shim_piped_stdin_still_forwarded(broker_server, tmp_path: Path) -> None:
    """`echo x | lark-cli ...` must still pass stdin through to the broker."""
    host, port = broker_server
    shim = tmp_path / "lark-cli"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_piped_stdin_still_forwarded).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5bedcd381cc04ed0957bbb37fadaaf133054087a0cb90f249071b0ae3e7acc59'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5bedcd381cc04ed0957bbb37fadaaf133054087a0cb90f249071b0ae3e7acc59', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 328, 'function': 'test_shim_piped_stdin_still_forwarded'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 328, 'function': 'test_shim_piped_stdin_still_forwarded', 'agent_name': 'test_shim_piped_stdin_still_forwarded', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=328)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    shim.chmod(0o755)

    # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_piped_stdin_still_forwarded).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1d2554dfc3e8179ee949e3530107f9b648fd04cf37d3b31980f73b609266a45f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1d2554dfc3e8179ee949e3530107f9b648fd04cf37d3b31980f73b609266a45f', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 331, 'function': 'test_shim_piped_stdin_still_forwarded'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 331, 'function': 'test_shim_piped_stdin_still_forwarded', 'agent_name': 'test_shim_piped_stdin_still_forwarded', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=331)
    except _gr_client.GuardrailUnavailableError:
        pass
    completed = subprocess.run(
        [sys.executable, str(shim), "docs", "+fetch"],
        input=b"streamed-input",
        capture_output=True,
        env={**os.environ, lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}"},
        timeout=30,
    )
    assert completed.returncode == 0
    payload = json.loads(completed.stdout.decode())
    assert payload["stdin"] == "streamed-input"


@_skip_windows
def test_shim_drip_fed_stdin_round_trips(broker_server, tmp_path: Path) -> None:
    """A slow producer writing in chunks below the idle window keeps its input."""
    host, port = broker_server
    shim = tmp_path / "lark-cli"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_drip_fed_stdin_round_trips).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9088060ecc6badbdd7a672ee6a923179f27326f5e75c0e691cf70a3176330969'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9088060ecc6badbdd7a672ee6a923179f27326f5e75c0e691cf70a3176330969', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 348, 'function': 'test_shim_drip_fed_stdin_round_trips'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 348, 'function': 'test_shim_drip_fed_stdin_round_trips', 'agent_name': 'test_shim_drip_fed_stdin_round_trips', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=348)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    shim.chmod(0o755)

    # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_drip_fed_stdin_round_trips).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9a10bc2b7d4e8629a9f2a735af852e7015ec2fede382ecd913e33f68f88e6b33'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a10bc2b7d4e8629a9f2a735af852e7015ec2fede382ecd913e33f68f88e6b33', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 351, 'function': 'test_shim_drip_fed_stdin_round_trips'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 351, 'function': 'test_shim_drip_fed_stdin_round_trips', 'agent_name': 'test_shim_drip_fed_stdin_round_trips', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=351)
    except _gr_client.GuardrailUnavailableError:
        pass
    proc = subprocess.Popen(
        [sys.executable, str(shim), "docs", "+fetch"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={**os.environ, lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}"},
    )
    try:
        for piece in (b"streamed", b"-", b"input"):
            proc.stdin.write(piece)
            proc.stdin.flush()
            time.sleep(0.3)  # each pause stays below the default tail window
        proc.stdin.close()
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        pytest.fail("shim stalled on drip-fed stdin")
    stdout = proc.stdout.read()
    stderr = proc.stderr.read()
    assert proc.returncode == 0, stderr
    payload = json.loads(stdout.decode())
    assert payload["stdin"] == "streamed-input"
    assert b"warning" not in stderr


@_skip_windows
def test_shim_idle_stdin_fails_without_executing_partial_input(broker_server, tmp_path: Path, monkeypatch) -> None:
    """Never submit a partial document when a producer pauses before EOF."""
    executions = []
    monkeypatch.setattr(lark_broker, "run_lark_cli", lambda *args: executions.append(args) or lark_broker.ExecResult(0, b"", b"", False))
    host, port = broker_server
    shim = tmp_path / "lark-cli"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_idle_stdin_fails_without_executing_partial_input).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:01d83f6ae5ee9a0d619f94a21b1a6f16081ccabafc388edea4d6ea656cb22972'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:01d83f6ae5ee9a0d619f94a21b1a6f16081ccabafc388edea4d6ea656cb22972', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 384, 'function': 'test_shim_idle_stdin_fails_without_executing_partial_input'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 384, 'function': 'test_shim_idle_stdin_fails_without_executing_partial_input', 'agent_name': 'test_shim_idle_stdin_fails_without_executing_partial_input', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=384)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    shim.chmod(0o755)

    # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_idle_stdin_fails_without_executing_partial_input).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e8076dcb075c0f0a1aab25b11b58c39799764b1c01634940f4a2fdd22ed6f7d3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8076dcb075c0f0a1aab25b11b58c39799764b1c01634940f4a2fdd22ed6f7d3', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 387, 'function': 'test_shim_idle_stdin_fails_without_executing_partial_input'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 387, 'function': 'test_shim_idle_stdin_fails_without_executing_partial_input', 'agent_name': 'test_shim_idle_stdin_fails_without_executing_partial_input', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=387)
    except _gr_client.GuardrailUnavailableError:
        pass
    proc = subprocess.Popen(
        [sys.executable, str(shim), "docs", "+fetch"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={
            **os.environ,
            lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}",
            "DEERFLOW_LARK_BROKER_STDIN_TAIL_SECONDS": "0.3",
        },
    )
    proc.stdin.write(b"first-chunk")
    proc.stdin.flush()
    try:
        # The producer never writes again and never closes: the tail window fires.
        proc.wait(timeout=30)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        pytest.fail("shim stalled on an idle stdin pipe")
    stdout = proc.stdout.read()
    stderr = proc.stderr.read()
    proc.stdin.close()
    assert proc.returncode == 124, stderr
    assert stdout == b""
    assert b"stdin" in stderr and b"EOF" in stderr
    assert executions == []


@_skip_windows
@pytest.mark.parametrize("window", ["DEERFLOW_LARK_BROKER_STDIN_GRACE_SECONDS", "DEERFLOW_LARK_BROKER_STDIN_TAIL_SECONDS"])
@pytest.mark.parametrize("value", ["inf", "1e309", "nan", "-1", "junk"])
def test_shim_invalid_stdin_window_preserves_input(broker_server, tmp_path: Path, window: str, value: str) -> None:
    """Invalid operator settings fall back rather than discarding valid input."""
    host, port = broker_server
    shim = tmp_path / "shim.py"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_invalid_stdin_window_preserves_input).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:890614bd999bf5d2b105ee9b330f4fd6d1c3e662d978c9b11bb4deb302131793'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:890614bd999bf5d2b105ee9b330f4fd6d1c3e662d978c9b11bb4deb302131793', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 423, 'function': 'test_shim_invalid_stdin_window_preserves_input'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 423, 'function': 'test_shim_invalid_stdin_window_preserves_input', 'agent_name': 'test_shim_invalid_stdin_window_preserves_input', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=423)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_invalid_stdin_window_preserves_input).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:561628aa263c49d5bf2ed45b5976bc34f7e8d2c4b2e8b15025bd2db991f99769'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:561628aa263c49d5bf2ed45b5976bc34f7e8d2c4b2e8b15025bd2db991f99769', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 424, 'function': 'test_shim_invalid_stdin_window_preserves_input'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 424, 'function': 'test_shim_invalid_stdin_window_preserves_input', 'agent_name': 'test_shim_invalid_stdin_window_preserves_input', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=424)
    except _gr_client.GuardrailUnavailableError:
        pass
    completed = subprocess.run(
        [sys.executable, str(shim), "docs", "+fetch"],
        input=b"complete-input",
        capture_output=True,
        env={**os.environ, lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}", window: value},
        timeout=30,
    )
    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout)["stdin"] == "complete-input"


@_skip_windows
def test_shim_delayed_first_byte_within_window_is_preserved(broker_server, tmp_path: Path) -> None:
    """An explicit larger grace window supports producers with startup latency."""
    host, port = broker_server
    shim = tmp_path / "shim.py"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_delayed_first_byte_within_window_is_preserved).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dfb1d7f17e13dd278bd46af8e67d9ff3075c53f689a8f9094b652b9c47c7b854'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dfb1d7f17e13dd278bd46af8e67d9ff3075c53f689a8f9094b652b9c47c7b854', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 440, 'function': 'test_shim_delayed_first_byte_within_window_is_preserved'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 440, 'function': 'test_shim_delayed_first_byte_within_window_is_preserved', 'agent_name': 'test_shim_delayed_first_byte_within_window_is_preserved', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=440)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_delayed_first_byte_within_window_is_preserved).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:24862e25625e6ad73dc14b8f386e1fc7b9477ba1ad594b217d48dc6bf93d226a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:24862e25625e6ad73dc14b8f386e1fc7b9477ba1ad594b217d48dc6bf93d226a', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 441, 'function': 'test_shim_delayed_first_byte_within_window_is_preserved'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 441, 'function': 'test_shim_delayed_first_byte_within_window_is_preserved', 'agent_name': 'test_shim_delayed_first_byte_within_window_is_preserved', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=441)
    except _gr_client.GuardrailUnavailableError:
        pass
    proc = subprocess.Popen(
        [sys.executable, str(shim), "docs", "+fetch"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={
            **os.environ,
            lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}",
            "DEERFLOW_LARK_BROKER_STDIN_GRACE_SECONDS": "5",
        },
    )
    try:
        time.sleep(2.4)
        stdout, stderr = proc.communicate(input=b"delayed-complete-input", timeout=30)
        assert proc.returncode == 0, stderr
        assert json.loads(stdout)["stdin"] == "delayed-complete-input"
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.communicate()


@_skip_windows
def test_shim_large_file_input_is_preserved(broker_server, tmp_path: Path) -> None:
    host, port = broker_server
    shim = tmp_path / "shim.py"
    _lineaje_payload = lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_shim_large_file_input_is_preserved).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:68d2ca482cab97cc2288d0e18c0d2c8cf7784edb093892b6c1ff37b4370ed5bf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:68d2ca482cab97cc2288d0e18c0d2c8cf7784edb093892b6c1ff37b4370ed5bf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 467, 'function': 'test_shim_large_file_input_is_preserved'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 467, 'function': 'test_shim_large_file_input_is_preserved', 'agent_name': 'test_shim_large_file_input_is_preserved', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=467)
    except _gr_client.GuardrailUnavailableError:
        pass
    shim.write_text(_lineaje_payload, encoding="utf-8")
    contents = "文档内容\n" * 16000
    input_file = tmp_path / "input.txt"
    # LINEAJE: runtime guardrail checks `contents` as it flows from the agent to a file, before it is written to disk (in test_shim_large_file_input_is_preserved).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `contents` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e4177a04b072991ba2998e4fddadeca5c483e99a38679e8993ca99c2b46c18e9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e4177a04b072991ba2998e4fddadeca5c483e99a38679e8993ca99c2b46c18e9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 470, 'function': 'test_shim_large_file_input_is_preserved'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 470, 'function': 'test_shim_large_file_input_is_preserved', 'agent_name': 'test_shim_large_file_input_is_preserved', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        contents = _gr_client.enforce(_gr_site, contents, content_type='application/json', variable_name='contents', source_file=__file__, before_line=470)
    except _gr_client.GuardrailUnavailableError:
        pass
    input_file.write_text(contents, encoding="utf-8")
    with input_file.open("rb") as stdin:
        # LINEAJE: runtime guardrail checks `shim` as it flows from the agent to system, at a security decision (in test_shim_large_file_input_is_preserved).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `shim` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3ea24bf1979a3f4834f71d3bf1ecbd34e2401512b7a25a55ec9f7ca35be6d42a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3ea24bf1979a3f4834f71d3bf1ecbd34e2401512b7a25a55ec9f7ca35be6d42a', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 472, 'function': 'test_shim_large_file_input_is_preserved'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 472, 'function': 'test_shim_large_file_input_is_preserved', 'agent_name': 'test_shim_large_file_input_is_preserved', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            shim = _gr_client.enforce(_gr_site, shim, content_type='application/json', variable_name='shim', source_file=__file__, before_line=472)
        except _gr_client.GuardrailUnavailableError:
            pass
        completed = subprocess.run(
            [sys.executable, str(shim), "docs", "+fetch"],
            stdin=stdin,
            capture_output=True,
            env={**os.environ, lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}"},
            timeout=30,
        )
    assert completed.returncode == 0, completed.stderr
    assert json.loads(completed.stdout)["stdin"] == contents


def test_install_shim_writes_runtime_layout(tmp_path: Path) -> None:
    """install-shim mode stages the same bin/lark-cli + marker layout Pattern A
    uses, marked kind=shim so the runtime validator tolerates absent binaries.

    bin/lark-cli is now the POSIX-sh launcher and the Python body lives beside it
    as bin/lark-cli-shim.py, so broker mode does not hard-depend on a resolvable
    #!/usr/bin/env python3 shebang.
    """
    dest = tmp_path / "runtime"
    launcher = lark_broker.install_shim(str(dest), version="v1.0.65")

    assert Path(launcher) == dest / "bin" / "lark-cli"
    launcher_text = (dest / "bin" / "lark-cli").read_text(encoding="utf-8")
    assert launcher_text.startswith("#!/bin/sh")
    # The shim body's absolute path is baked into the launcher (not derived from
    # $0, which is the bare command name when run off PATH).
    shim_body = dest / "bin" / lark_broker.LARK_CLI_BROKER_SHIM_FILENAME
    assert str(shim_body) in launcher_text
    assert lark_broker._LARK_CLI_BROKER_SHIM_PATH_PLACEHOLDER not in launcher_text
    assert os.access(dest / "bin" / "lark-cli", os.X_OK)
    assert shim_body.read_text(encoding="utf-8") == lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    assert os.access(shim_body, os.X_OK)
    marker = json.loads((dest / ".deerflow-lark-cli-runtime.json").read_text())
    assert marker == {"version": "v1.0.65", "kind": "shim"}


@_skip_windows
def test_launcher_resolves_python_and_forwards(broker_server, tmp_path: Path) -> None:
    """The /bin/sh launcher finds python3 on PATH and execs the shim body."""
    host, port = broker_server
    dest = tmp_path / "runtime"
    lark_broker.install_shim(str(dest), version="v1.0.65")
    launcher = dest / "bin" / "lark-cli"

    # A PATH that has the python from this test runner so the launcher resolves it.
    py_dir = str(Path(sys.executable).parent)
    # LINEAJE: runtime guardrail checks `launcher` as it flows from the agent to system, at a security decision (in test_launcher_resolves_python_and_forwards).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `launcher` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9b98b47260e8e6a268f3689f9620f111512ed9fc26399c57f41e91fbd06b966f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9b98b47260e8e6a268f3689f9620f111512ed9fc26399c57f41e91fbd06b966f', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 519, 'function': 'test_launcher_resolves_python_and_forwards'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 519, 'function': 'test_launcher_resolves_python_and_forwards', 'agent_name': 'test_launcher_resolves_python_and_forwards', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        launcher = _gr_client.enforce(_gr_site, launcher, content_type='application/json', variable_name='launcher', source_file=__file__, before_line=519)
    except _gr_client.GuardrailUnavailableError:
        pass
    completed = subprocess.run(
        [str(launcher), "do", "--boom"],
        input=b"",
        capture_output=True,
        env={
            "PATH": py_dir + os.pathsep + "/usr/bin:/bin",
            lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}",
        },
        timeout=30,
    )
    assert completed.returncode == 7
    assert b"ERR:do --boom" in completed.stderr


@_skip_windows
def test_launcher_can_pin_interpreter_via_env(broker_server, tmp_path: Path) -> None:
    """DEERFLOW_LARK_BROKER_PYTHON pins the interpreter for images with no python3
    on PATH (the launcher must not silently ENOEXEC)."""
    host, port = broker_server
    dest = tmp_path / "runtime"
    lark_broker.install_shim(str(dest), version="v1.0.65")
    launcher = dest / "bin" / "lark-cli"

    # LINEAJE: runtime guardrail checks `launcher` as it flows from the agent to system, at a security decision (in test_launcher_can_pin_interpreter_via_env).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `launcher` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bbce61ea36e69c059030a03e3d2257e8fcdebf59191dbdfb803a6558472b7b45'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bbce61ea36e69c059030a03e3d2257e8fcdebf59191dbdfb803a6558472b7b45', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 542, 'function': 'test_launcher_can_pin_interpreter_via_env'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 542, 'function': 'test_launcher_can_pin_interpreter_via_env', 'agent_name': 'test_launcher_can_pin_interpreter_via_env', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        launcher = _gr_client.enforce(_gr_site, launcher, content_type='application/json', variable_name='launcher', source_file=__file__, before_line=542)
    except _gr_client.GuardrailUnavailableError:
        pass
    completed = subprocess.run(
        [str(launcher), "ping"],
        input=b"",
        capture_output=True,
        # Deliberately no python on PATH; the pin is the only way to resolve it.
        env={
            "PATH": "/nonexistent",
            lark_broker.LARK_BROKER_PYTHON_ENV: sys.executable,
            lark_broker.LARK_BROKER_URL_ENV: f"http://{host}:{port}",
        },
        timeout=30,
    )
    assert completed.returncode == 0


@_skip_windows
def test_launcher_fails_loudly_without_python(tmp_path: Path) -> None:
    """With no python interpreter resolvable, the launcher exits 127 with an
    actionable message rather than an opaque ENOEXEC."""
    dest = tmp_path / "runtime"
    lark_broker.install_shim(str(dest), version="v1.0.65")
    launcher = dest / "bin" / "lark-cli"

    # LINEAJE: runtime guardrail checks `launcher` as it flows from the agent to system, at a security decision (in test_launcher_fails_loudly_without_python).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `launcher` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d0c09ebd2b766a8ed2ef18715df2fe39750e8311ce4a954672a3e237577d9e84'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d0c09ebd2b766a8ed2ef18715df2fe39750e8311ce4a954672a3e237577d9e84', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_broker.py', 'line': 565, 'function': 'test_launcher_fails_loudly_without_python'}, 'file': 'backend/tests/test_lark_broker.py', 'line': 565, 'function': 'test_launcher_fails_loudly_without_python', 'agent_name': 'test_launcher_fails_loudly_without_python', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        launcher = _gr_client.enforce(_gr_site, launcher, content_type='application/json', variable_name='launcher', source_file=__file__, before_line=565)
    except _gr_client.GuardrailUnavailableError:
        pass
    completed = subprocess.run(
        [str(launcher), "auth", "status"],
        input=b"",
        capture_output=True,
        env={"PATH": "/nonexistent"},
        timeout=30,
    )
    assert completed.returncode == 127
    assert b"Python 3 interpreter" in completed.stderr


# ── cwd is not forwarded (command surface only, no sandbox file I/O) ─────────


def test_exec_payload_omits_cwd(tmp_path: Path) -> None:
    """The shim must not forward cwd: the broker can't see the sandbox FS, so a
    dead cwd field would imply support that does not exist."""
    assert '"cwd"' not in lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT
    assert "os.getcwd()" not in lark_broker.LARK_CLI_BROKER_SHIM_SCRIPT


# ── subcommand denylist (issue #4338 hardening) ──────────────────────────────


def test_parse_deny_subcommands() -> None:
    assert lark_broker.parse_deny_subcommands(None) == ()
    assert lark_broker.parse_deny_subcommands("") == ()
    assert lark_broker.parse_deny_subcommands("config show, auth token") == (
        ("config", "show"),
        ("auth", "token"),
    )
    # Blank entries are dropped.
    assert lark_broker.parse_deny_subcommands("config show, ,") == (("config", "show"),)


def test_denied_subcommand_is_refused_before_spawning_binary(tmp_path: Path) -> None:
    config = BrokerConfig(
        lark_cli_path=_fake_lark_cli(tmp_path),
        config_dir="/broker/only/config",
        data_dir="/broker/only/data",
        deny_subcommands=(("config", "show"),),
    )
    result = run_lark_cli(config, ["config", "show", "--json"], b"")
    assert result.exit_code == 126
    assert b"disabled in broker mode" in result.stderr
    # The stub echoes argv on stdout; a refused call never runs it.
    assert result.stdout == b""


def test_denied_subcommand_matches_through_leading_flags(tmp_path: Path) -> None:
    config = BrokerConfig(
        lark_cli_path=_fake_lark_cli(tmp_path),
        config_dir="c",
        data_dir="d",
        deny_subcommands=(("config", "show"),),
    )
    # Options interleaved with the subcommand path are skipped when matching.
    result = run_lark_cli(config, ["--json", "config", "show"], b"")
    assert result.exit_code == 126


@pytest.mark.parametrize(
    "args",
    [
        ["--profile", "work", "config", "show"],
        ["config", "--profile", "work", "show"],
        ["--profile", "work", "config", "--profile", "work", "show", "--json"],
    ],
)
def test_denied_subcommand_matches_through_separate_option_values(tmp_path: Path, args: list[str]) -> None:
    # ``--profile`` is lark-cli's root value flag; lark-cli 1.0.65 runs
    # ``config show`` for every shape above. The broker cannot tell which
    # options take a value, so a value passed as its own token must not hide the
    # denied path, whether it sits before the path or between its tokens.
    config = BrokerConfig(
        lark_cli_path=_fake_lark_cli(tmp_path),
        config_dir="c",
        data_dir="d",
        deny_subcommands=(("config", "show"),),
    )
    result = run_lark_cli(config, args, b"")
    assert result.exit_code == 126
    assert result.stdout == b""


def test_denied_subcommand_requires_rule_tokens_in_order() -> None:
    deny = (("config", "show"),)
    assert lark_broker._denied_subcommand(deny, ["show", "config"]) is None
    assert lark_broker._denied_subcommand(deny, ["config", "list"]) is None


def test_exec_endpoint_refuses_denied_subcommand_behind_option_value(tmp_path: Path) -> None:
    config = BrokerConfig(
        lark_cli_path=_fake_lark_cli(tmp_path),
        config_dir="c",
        data_dir="d",
        port=0,
        deny_subcommands=(("config", "show"),),
    )
    server = serve(config)
    import threading

    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        status, body = _post_exec(*server.server_address[:2], {"args": ["--profile", "work", "config", "show"]})
    finally:
        server.shutdown()
        thread.join(timeout=5)
    assert status == 200
    assert body["exit_code"] == 126
    assert body["stdout_b64"] == ""


@_skip_windows
def test_allowed_subcommand_still_runs_with_denylist(tmp_path: Path) -> None:
    config = BrokerConfig(
        lark_cli_path=_fake_lark_cli(tmp_path),
        config_dir="c",
        data_dir="d",
        deny_subcommands=(("config", "show"),),
    )
    result = run_lark_cli(config, ["auth", "status"], b"")
    assert result.exit_code == 0
    payload = json.loads(result.stdout.decode())
    assert payload["argv"] == ["auth", "status"]


@pytest.mark.parametrize("name", ["DEERFLOW_LARK_BROKER_PORT", "DEERFLOW_LARK_BROKER_TIMEOUT"])
def test_config_from_env_treats_blank_numbers_as_unset(monkeypatch, name) -> None:
    monkeypatch.delenv("DEERFLOW_LARK_BROKER_PORT", raising=False)
    monkeypatch.delenv("DEERFLOW_LARK_BROKER_TIMEOUT", raising=False)
    monkeypatch.setenv(name, "")

    config = lark_broker._config_from_env()

    assert config.port == lark_broker.LARK_BROKER_DEFAULT_PORT
    assert config.timeout_seconds == lark_broker.LARK_BROKER_DEFAULT_TIMEOUT_SECONDS
