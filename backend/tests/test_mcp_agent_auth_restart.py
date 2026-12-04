"""Kill a real Gateway during a task call and recover through its HTTP API.

Only the model and remote OAuth/MCP service are deterministic fixtures. Auth,
admission, task submission, leases, SQLite recovery and both Gateway lifespans
run in production code, in distinct OS processes over loopback TCP.
"""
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
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from contextlib import closing, contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs

import httpx
import pytest
from support.mcp_agent_auth import agent_auth_env as agent_auth_env

from deerflow.config.agents_config import load_agent_config
from deerflow.mcp.agent_auth import agent_definition_digest

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.skipif(os.name != "posix", reason="Verifies SIGKILL and OS-process lease recovery")


def _until(check, *, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _until).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:320e20d322c8115554eb1ed0da120eba6cefee2c5ca55e59988312f4df13bfb0'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:320e20d322c8115554eb1ed0da120eba6cefee2c5ca55e59988312f4df13bfb0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 39, 'function': '_until'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 39, 'function': '_until', 'agent_name': '_until', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return result
        # This polls observable HTTP state; correctness never depends on a delay.
        time.sleep(0.05)
    raise AssertionError(f"Timed out waiting for {check}")


@contextmanager
def _remote_service(operation):
    state = SimpleNamespace(generation=1, reached=threading.Event(), release=threading.Event(), calls=[], tokens=[])

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def reply(self, status, payload=None):
            # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to an external endpoint, before it leaves the application (in Handler.reply).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:07f0b04c284ba8d379d8e70da75d32b5478d8a769e28f9a1f4815674f6ecdae8'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:07f0b04c284ba8d379d8e70da75d32b5478d8a769e28f9a1f4815674f6ecdae8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 54, 'function': '_remote_service.Handler.reply'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 54, 'function': 'reply', 'agent_name': 'Handler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                payload = _gr_client.enforce(_gr_site, payload, content_type='application/json', variable_name='payload', source_file=__file__, before_line=54)
            except _gr_client.GuardrailUnavailableError:
                pass
            body = json.dumps(payload).encode() if payload is not None else b""
            try:
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass  # The killed Gateway cannot receive the parked response.

        def do_GET(self):
            self.reply(405)

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            if self.path == "/token":
                form = parse_qs(body.decode())
                if form.get("client_id") != ["research-client"] or form.get("client_secret") != ["test-client-secret"]:
                    return self.reply(401)
                token = f"research-client-{len(state.tokens) + 1}"
                state.tokens.append(token)
                return self.reply(200, {"access_token": token, "expires_in": 3600})
            message = json.loads(body)
            if "id" not in message:
                return self.reply(202)
            method = message["method"]
            if method == "initialize":
                result = {"protocolVersion": message["params"]["protocolVersion"], "capabilities": {"tools": {}}, "serverInfo": {"name": "restart-test", "version": "1"}}
            elif method == "tools/list":
                result = {"tools": [{"name": name, "description": name, "inputSchema": {"type": "object", "properties": {} if name == "submit_job" else {"task_id": {"type": "string"}}}} for name in ("submit_job", "poll_job", "cancel_job")]}
            elif method == "tools/call":
                name = message["params"]["name"]
                headers = self.headers.get_all("Authorization") or []
                state.calls.append({"generation": state.generation, "tool": name, "authorization": headers})
                if len(headers) != 1 or headers[0] not in ["Bearer " + token for token in state.tokens]:
                    return self.reply(401)
                if state.generation == 1 and name == operation + "_job":
                    state.reached.set()
                    if not state.release.wait(timeout=45):
                        return self.reply(500, {"error": "Test barrier timed out"})
                result = {"isError": False, "content": [], "structuredContent": {"task_id": "remote-1", "status": "cancelled" if name == "cancel_job" else "running", "poll_after_seconds": 1}}
            else:
                return self.reply(400)
            self.reply(200, {"jsonrpc": "2.0", "id": message["id"], "result": result})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", state
    finally:
        state.release.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@contextmanager
def _gateway(tmp_path, client, port, generation):
    # Exclude ambient provider credentials and point dotenv/config/home at
    # temporary files. The child resolves its model through normal config.
    env = {key: os.environ[key] for key in ("PATH", "HOME", "TMPDIR", "LANG") if key in os.environ}
    env.update(
        PYTHONPATH=os.pathsep.join((str(ROOT / "backend"), str(ROOT / "backend/tests"))),
        DEER_FLOW_HOME=str(tmp_path),
        DEER_FLOW_PROJECT_ROOT=str(ROOT),
        DEER_FLOW_CONFIG_PATH=str(tmp_path / "config.yaml"),
        DEER_FLOW_EXTENSIONS_CONFIG_PATH=str(tmp_path / "extensions.json"),
        DEER_FLOW_ENV_FILE=str(tmp_path / "empty.env"),
        DEER_FLOW_AUTH_DISABLED="0",
        GATEWAY_WORKERS="1",
        WEB_CONCURRENCY="1",
        AUTH_JWT_SECRET="isolated-gateway-restart-test-secret-1234567890",
        NO_PROXY="127.0.0.1,localhost",  # Also overrides macOS system proxies.
        PYTHONIOENCODING="utf-8",
    )
    log_path = tmp_path / f"gateway-{generation}.log"
    with log_path.open("w", encoding="utf-8") as log:
        # LINEAJE: runtime guardrail checks `port` as it flows from the agent to system, at a security decision (in _gateway).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `port` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b6bd7c8975e844bd108c2282248c7940223dc6754f91e8b3284062b849358fc1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b6bd7c8975e844bd108c2282248c7940223dc6754f91e8b3284062b849358fc1', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 132, 'function': '_gateway'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 132, 'function': '_gateway', 'agent_name': '_gateway', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            port = _gr_client.enforce(_gr_site, port, content_type='application/json', variable_name='port', source_file=__file__, before_line=132)
        except _gr_client.GuardrailUnavailableError:
            pass
        process = subprocess.Popen([sys.executable, "-m", "uvicorn", "app.gateway.app:app", "--host", "127.0.0.1", "--port", str(port), "--log-level", "warning"], cwd=tmp_path, env=env, stdout=log, stderr=subprocess.STDOUT)
        try:

            def healthy():
                assert process.poll() is None, log_path.read_text(encoding="utf-8")[-8000:]
                try:
                    return client.get("/health").status_code == 200
                except httpx.TransportError:
                    return False

            _until(healthy, seconds=45)
            yield process
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


def _write_config(path, data):
    replacement = path.with_suffix(".new")
    # LINEAJE: runtime guardrail checks `data` as it flows from the agent to an external endpoint, before it leaves the application (in _write_config).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `data` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:16a92c94ae0715160a850a829b573a1740121644d139a75784d647f118dca49f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:16a92c94ae0715160a850a829b573a1740121644d139a75784d647f118dca49f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 152, 'function': '_write_config'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 152, 'function': '_write_config', 'agent_name': '_write_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        data = _gr_client.enforce(_gr_site, data, content_type='application/json', variable_name='data', source_file=__file__, before_line=152)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(data)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:52e04e3c12d1b8d00b0b1d88bcf6cd853f06fed7a8c028433ecdd0f3a415d96f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:52e04e3c12d1b8d00b0b1d88bcf6cd853f06fed7a8c028433ecdd0f3a415d96f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 152, 'function': '_write_config'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 152, 'function': '_write_config', 'agent_name': '_write_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=152)
    except _gr_client.GuardrailUnavailableError:
        pass
    replacement.write_text(_lineaje_payload, encoding="utf-8")
    replacement.replace(path)


@pytest.mark.parametrize("operation", ["poll", "cancel"])
@pytest.mark.parametrize("policy_change", ["definition", "revocation", "destination"])
def test_gateway_process_restart_keeps_task_identity_and_enforces_revocation(agent_auth_env, tmp_path, operation, policy_change):
    revoked = policy_change == "revocation"
    denied = policy_change != "definition"
    env = agent_auth_env
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    with _remote_service(operation) as (remote_url, remote), httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=30, trust_env=False) as client:
        data = env.config.model_dump(mode="json", exclude={"extensions"})
        data.update(
            models=[{"name": "offline", "use": "support.mcp_agent_auth:AgentAuthModel", "model": "offline", "supports_tool_calling": True}],
            agents_api={"enabled": True},
            database={"backend": "sqlite", "sqlite_dir": str(tmp_path / "db")},
            title={"enabled": False},
            memory={"enabled": False},
            summarization={"enabled": False},
            tool_search={"enabled": False},
            mcp_tasks={"enabled": True, "poll_interval_seconds": 1, "lease_seconds": 5},
        )
        binding = data["mcp_agent_auth"]["research-tickets"]
        binding["oauth"].update(token_url=remote_url + "/token", client_secret="test-client-secret")
        config_path = tmp_path / "config.yaml"
        _write_config(config_path, data)
        server = env.config.extensions.mcp_servers["tickets"].model_dump(mode="json")
        server.update(url=remote_url + "/mcp", task_toolsets=[{"name": "job", "submit_tool": "submit_job", "status_tool": "poll_job", "cancel_tool": "cancel_job"}])
        _lineaje_payload = json.dumps({"mcpServers": {"tickets": server}})
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_gateway_process_restart_keeps_task_identity_and_enforces_revocation).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fbc4b15321b481e136e91f83bea27a7374b492ecf27b2e6a703f76460974b027'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fbc4b15321b481e136e91f83bea27a7374b492ecf27b2e6a703f76460974b027', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 183, 'function': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 183, 'function': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation', 'agent_name': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=183)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "extensions.json").write_text(_lineaje_payload, encoding="utf-8")
        (tmp_path / "empty.env").touch()

        def request(method, path, *, expected=200, **kwargs):
            response = client.request(method, path, **kwargs)
            assert response.status_code == expected, response.text
            return response.json()

        with _gateway(tmp_path, client, port, 1) as first:
            owner = request("POST", "/api/v1/auth/register", expected=201, json={"email": "restart@example.com", "password": "isolated-test-password-123"})["id"]
            client.headers["X-CSRF-Token"] = client.cookies["csrf_token"]
            request("POST", "/api/agents", expected=201, json={"name": env.agent.name, "soul": env.soul, "tool_groups": ["mcp"], "skills": []})
            agent = load_agent_config(env.agent.name, user_id=owner)
            original_digest = agent_definition_digest(agent, env.soul)
            binding.update(owners=[owner], definition_digests=[original_digest])
            _write_config(config_path, data)
            thread_id = request("POST", "/api/threads", json={})["thread_id"]
            _lineaje_json = {"assistant_id": "lead_agent", "input": {"messages": [{"role": "user", "content": "Submit a job."}]}, "context": {"agent_name": env.agent.name, "mode": "flash", "subagent_enabled": False}}
            # LINEAJE: runtime guardrail checks `_lineaje_json` as it flows from the agent to a tool, before the tool runs (in Handler.request).
            #   Detected: this statement moves data from the agent to a tool with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_json` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:9409d139bc621e70c7eae37efe1b3afb6ab2d3149f6ec030e01fbfe2924c975f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9409d139bc621e70c7eae37efe1b3afb6ab2d3149f6ec030e01fbfe2924c975f', phase='pre_tool', boundary={'source': 'agent_message', 'sink': 'tool_result'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='tool', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'function': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation', 'line': 203}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 84, 'name': 'mcp-server--test-mcp-agent-auth-restart', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 200, 'function': 'request', 'agent_name': 'Handler', 'agent_name_source': 'inferred_from_class', 'boundary_id': 'bnd:0ec9e6d86956426b'})
            try:
                _lineaje_json = _gr_client.enforce(_gr_site, _lineaje_json, content_type='application/json', variable_name='_lineaje_json', source_file=__file__, before_line=200)
            except _gr_client.GuardrailUnavailableError:
                pass
            request(
                "POST",
                f"/api/threads/{thread_id}/runs/wait",
                json=_lineaje_json,
            )
            tasks = request("GET", f"/api/threads/{thread_id}/mcp-tasks")
            assert len(tasks) == 1, tasks
            task_url = f"/api/threads/{thread_id}/mcp-tasks/{tasks[0]['task_id']}"
            if operation == "cancel":
                request("POST", task_url + "/cancel")
            assert remote.reached.wait(timeout=20), remote.calls
            first.kill()
            first.wait(timeout=10)
            assert first.returncode == -signal.SIGKILL

        # Inspect production writes only; never manufacture a recoverable row.
        with closing(sqlite3.connect(tmp_path / "db/deerflow.db")) as connection:
            driver_data = json.loads(connection.execute("SELECT driver_data FROM mcp_tasks WHERE id = ?", (tasks[0]["task_id"],)).fetchone()[0])
        assert driver_data["agent_auth"]["definition_digest"] == original_digest
        # LINEAJE: runtime guardrail checks `driver_data` as it flows from the agent to an external endpoint, before it leaves the application (in test_gateway_process_restart_keeps_task_identity_and_enforces_revocation).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `driver_data` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2fb76a32379e6240adcf9a7cb97e9242de7a38170ac534d144217a713f27a7e2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2fb76a32379e6240adcf9a7cb97e9242de7a38170ac534d144217a713f27a7e2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 219, 'function': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 219, 'function': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation', 'agent_name': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            driver_data = _gr_client.enforce(_gr_site, driver_data, content_type='application/json', variable_name='driver_data', source_file=__file__, before_line=219)
        except _gr_client.GuardrailUnavailableError:
            pass
        assert "test-client-secret" not in json.dumps(driver_data)

        new_soul = "Reviewed definition revision two."
        # LINEAJE: runtime guardrail checks `new_soul` as it flows from the agent to a file, before it is written to disk (in test_gateway_process_restart_keeps_task_identity_and_enforces_revocation).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `new_soul` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:44b3ff6a58394fc6f37112ff8df72f7a106de8ba262f1213a251c123f2e708c8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:44b3ff6a58394fc6f37112ff8df72f7a106de8ba262f1213a251c123f2e708c8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 222, 'function': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 222, 'function': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation', 'agent_name': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            new_soul = _gr_client.enforce(_gr_site, new_soul, content_type='application/json', variable_name='new_soul', source_file=__file__, before_line=222)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "users" / owner / "agents" / env.agent.name / "SOUL.md").write_text(new_soul, encoding="utf-8")
        binding["definition_digests"] = [agent_definition_digest(agent, new_soul)]
        binding["enabled"] = not revoked
        _write_config(config_path, data)
        if policy_change == "destination":
            server["url"] = remote_url + "/replacement-mcp"
            _write_config(tmp_path / "extensions.json", {"mcpServers": {"tickets": server}})
        remote.generation = 2
        remote.release.set()
        with _gateway(tmp_path, client, port, 2) as second:
            assert second.pid != first.pid
            target_status = "failed" if denied else "cancelled" if operation == "cancel" else "working"

            def recovered():
                record = request("GET", task_url)
                sent = [call for call in remote.calls if call["generation"] == 2 and call["tool"] == operation + "_job"]
                return record if record["status"] == target_status and (denied or sent) else None

            result = _until(recovered)
            # LINEAJE: runtime guardrail checks `result` as it flows from a tool to the agent, after the tool returns (in Handler.request).
            #   Detected: this statement moves data from a tool to the agent with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `result` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:035884323d2a77d85e83451669b7354778124e965f968f9ff9388d6e2d9eb39c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:035884323d2a77d85e83451669b7354778124e965f968f9ff9388d6e2d9eb39c', phase='post_tool', boundary={'source': 'tool_result', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='tool', destination_type='agent', components={'source': {'entity_type': 'agent', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'function': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation', 'line': 240}, 'destination': {'entity_type': 'mcp_server', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 84, 'name': 'mcp-server--test-mcp-agent-auth-restart', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 240, 'function': 'request', 'agent_name': 'Handler', 'agent_name_source': 'inferred_from_class', 'boundary_id': 'bnd:0ec9e6d86956426b'})
            try:
                result = _gr_client.enforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=240)
            except _gr_client.GuardrailUnavailableError:
                pass
            if operation == "cancel":
                assert result["cancel_attempt_count"] >= 2, result
            later_calls = [call for call in remote.calls if call["generation"] == 2]
            if denied:
                assert result["error"], result
                assert later_calls == []
                assert remote.tokens == ["research-client-1"]
            else:
                assert any(call["tool"] == operation + "_job" for call in later_calls)
                assert all(call["authorization"] == ["Bearer research-client-2"] for call in later_calls)
                assert remote.tokens == ["research-client-1", "research-client-2"]
            _lineaje_payload = (json.dumps(
                    {
                        "operation": operation,
                        "policy_change": policy_change,
                        "old_pid": first.pid,
                        "new_pid": second.pid,
                        "old_exit": first.returncode,
                        "task_status": result["status"],
                        "token_acquisitions": len(remote.tokens),
                        "calls": remote.calls,
                    },
                    indent=2,
                ))
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in Handler.request).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:bae6357c841886e0752a2926013f230885adb1dd117ee16d4cc1417f83e9bf51'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bae6357c841886e0752a2926013f230885adb1dd117ee16d4cc1417f83e9bf51', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 158, 'name': 'offline'}, 'invocation': {'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 252, 'function': 'test_gateway_process_restart_keeps_task_identity_and_enforces_revocation'}, 'file': 'backend/tests/test_mcp_agent_auth_restart.py', 'line': 252, 'function': 'request', 'agent_name': 'Handler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=252)
            except _gr_client.GuardrailUnavailableError:
                pass
            (tmp_path / "evidence.json").write_text(
                _lineaje_payload,
                encoding="utf-8",
            )
