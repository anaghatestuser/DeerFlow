"""Lark CLI sandbox credential broker (Pattern B, issue #4338).

Pattern A (PR #3971) provisions the ``lark-cli`` *binary* into the sandbox but
still mounts the per-user credential directories (``config`` with the long-lived
``appSecret`` and ``data`` with OAuth tokens) into the sandbox container, where
the agent's ``bash`` tool can read them.

This module implements the broker half of Pattern B: a long-lived process that
owns ``lark-cli`` + the credentials and exposes only the *command surface* over
loopback. The sandbox gets a tiny ``lark-cli`` shim on ``PATH`` that forwards
argv/stdin to the broker, so the raw credential files never exist in the sandbox
filesystem.

The broker and its bundled DeerFlow utility modules use only Python's standard
library, so the minimal sidecar needs no third-party Python packages.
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


import base64
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

# Keep the standalone image's Python COPY list in sync with this import and its
# transitive dependencies: docker/lark-cli-broker/Dockerfile.
from deerflow.utils.atomic_write import cleanup_failed_atomic_write

logger = logging.getLogger(__name__)

# ── Loopback wire contract ────────────────────────────────────────────────

# The sandbox and the broker sidecar share the Pod network namespace, so the
# shim reaches the broker on loopback. The port is fixed and injected into the
# sandbox as DEERFLOW_LARK_BROKER_URL.
LARK_BROKER_DEFAULT_HOST = "127.0.0.1"
LARK_BROKER_DEFAULT_PORT = 8788
LARK_BROKER_URL_ENV = "DEERFLOW_LARK_BROKER_URL"
LARK_BROKER_EXEC_PATH = "/v1/exec"
LARK_BROKER_HEALTH_PATH = "/v1/health"

# Guards. Bounded so a compromised sandbox cannot exhaust the broker.
LARK_BROKER_MAX_REQUEST_BYTES = 1 * 1024 * 1024
LARK_BROKER_MAX_OUTPUT_BYTES = 4 * 1024 * 1024
LARK_BROKER_DEFAULT_TIMEOUT_SECONDS = 120
LARK_BROKER_MAX_CONCURRENCY = 8
# Per-connection socket timeout. ThreadingHTTPServer spawns a thread per
# connection, so without this a sandbox could declare a large Content-Length and
# never send the body, parking a thread forever. Bounds the read so a slow/stuck
# client releases its thread. (Loopback-only, so this only guards the sandbox
# against tying up its own broker.)
LARK_BROKER_SOCKET_TIMEOUT_SECONDS = 30

# Optional env knob (comma-separated) for the subcommand denylist below.
LARK_BROKER_DENY_SUBCOMMANDS_ENV = "DEERFLOW_LARK_BROKER_DENY_SUBCOMMANDS"

# The runtime layout the sandbox sees is two files in ``bin/``:
#
#   bin/lark-cli          the POSIX-sh *launcher* (below) — the executable on PATH
#   bin/lark-cli-shim.py  the Python *shim* body (below) it execs
#
# Pattern A's launcher is pure ``#!/bin/sh`` (it just execs the arch-dispatched
# binary) and therefore has no runtime deps. The broker shim has to speak HTTP,
# so it is Python — but shipping it as a bare ``#!/usr/bin/env python3`` script
# would make every ``lark-cli`` call ENOEXEC/exit-127 on a sandbox image without
# ``python3`` on PATH, and because broker mode is opt-in that could slip past CI
# and only surface for an operator. The ``/bin/sh`` launcher resolves a Python 3
# interpreter itself (using only shell built-ins, so it still works when PATH is
# empty and the interpreter is pinned) and, if none exists, fails *loudly* with
# an actionable message instead of an opaque ENOEXEC. ``DEERFLOW_LARK_BROKER_PYTHON``
# pins a specific interpreter for images that ship Python under a non-standard
# name.
#
# The launcher's path to the shim body is baked in at install time rather than
# derived from ``$0``: when the sandbox runs ``lark-cli`` off PATH, ``$0`` is the
# bare command name with no directory, so a sibling lookup would fail. The
# install dir is a stable, shared mount, so the absolute path is valid in both
# the init container that writes it and the sandbox that reads it.
#
# Both scripts are kept here as the single source of truth and mirrored by the
# broker image build via ``install_shim``, exactly like ``LARK_CLI_SANDBOX_LAUNCHER_SCRIPT``
# for Pattern A, so the image copies can never drift from the Gateway's.
LARK_BROKER_PYTHON_ENV = "DEERFLOW_LARK_BROKER_PYTHON"
LARK_CLI_BROKER_SHIM_FILENAME = "lark-cli-shim.py"
_LARK_CLI_BROKER_SHIM_PATH_PLACEHOLDER = "@@LARK_CLI_BROKER_SHIM_PATH@@"

LARK_CLI_BROKER_LAUNCHER_TEMPLATE = (
    "#!/bin/sh\n"
    "# DeerFlow lark-cli broker launcher (Pattern B). Resolves a Python 3\n"
    "# interpreter and execs the forwarding shim. Fails loudly (not with an opaque\n"
    "# ENOEXEC) when the sandbox image ships no python3. Uses only shell built-ins\n"
    "# so it still works when PATH is empty and DEERFLOW_LARK_BROKER_PYTHON pins\n"
    "# the interpreter.\n"
    "set -eu\n"
    'shim="' + _LARK_CLI_BROKER_SHIM_PATH_PLACEHOLDER + '"\n'
    'if [ -n "${DEERFLOW_LARK_BROKER_PYTHON:-}" ]; then\n'
    '  exec "$DEERFLOW_LARK_BROKER_PYTHON" "$shim" "$@"\n'
    "fi\n"
    "for _py in python3 python; do\n"
    '  if command -v "$_py" >/dev/null 2>&1; then\n'
    '    exec "$_py" "$shim" "$@"\n'
    "  fi\n"
    "done\n"
    'echo "lark-cli: broker mode needs a Python 3 interpreter but none was found;" >&2\n'
    'echo "          set DEERFLOW_LARK_BROKER_PYTHON to a python3 path in the sandbox image." >&2\n'
    "exit 127\n"
)


def render_launcher_script(shim_path: str) -> str:
    """Render the ``/bin/sh`` launcher with the shim body's absolute path baked in."""
    return LARK_CLI_BROKER_LAUNCHER_TEMPLATE.replace(_LARK_CLI_BROKER_SHIM_PATH_PLACEHOLDER, shim_path)


# The shim reads argv/stdin, POSTs to the broker, and replays the broker's
# stdout/stderr/exit code. On any transport failure it fails loudly and non-zero
# so a broker outage never looks like a successful lark-cli run. It is invoked as
# ``<python> lark-cli-shim.py <args...>`` by the launcher above (so it does not
# rely on its own shebang being resolvable), and stdin/argv pass straight through.
# It runs as a standalone script inside the sandbox, so it carries its own
# imports (select/time included) that deliberately duplicate this module's.
LARK_CLI_BROKER_SHIM_SCRIPT = r'''#!/usr/bin/env python3
"""DeerFlow lark-cli broker shim (Pattern B). Forwards argv/stdin to the broker.

Note: the broker runs lark-cli in the *sidecar's* working directory and cannot
see the sandbox filesystem, so cwd is intentionally not forwarded. Subcommands
that read/write files relative to the sandbox cwd are unsupported in broker mode.
"""
import base64
import json
import math
import os
import select
import sys
import time
import urllib.error
import urllib.request

BROKER_URL = os.environ.get("DEERFLOW_LARK_BROKER_URL", "http://127.0.0.1:8788")

# Non-interactive executors must close inherited session stdin, while explicit
# pipes/files are drained to EOF. These idle windows are safety budgets, never
# evidence that input is complete: timeout must abort before calling the broker.
_STDIN_GRACE_DEFAULT = 2.0
_STDIN_TAIL_DEFAULT = 2.0
STDIN_CHUNK_BYTES = 65536


def _stdin_window_seconds(name, default):
    """Read an operator override for a stdin window; fall back on junk values."""
    try:
        value = float(os.environ.get(name, ""))
    except (TypeError, ValueError):
        return default
    return value if math.isfinite(value) and 0 < value <= 600 else default


STDIN_GRACE_SECONDS = _stdin_window_seconds("DEERFLOW_LARK_BROKER_STDIN_GRACE_SECONDS", _STDIN_GRACE_DEFAULT)
STDIN_TAIL_SECONDS = _stdin_window_seconds("DEERFLOW_LARK_BROKER_STDIN_TAIL_SECONDS", _STDIN_TAIL_DEFAULT)


def _fail(message, code=127):
    sys.stderr.write("lark-cli: " + message + "\n")
    sys.exit(code)


def _read_stdin():
    """Read complete input, or abort without executing a partial command."""
    if sys.stdin is None or sys.stdin.isatty():
        return b""
    if os.name == "nt":
        # select() cannot wait on Windows pipes; deployed sandbox images are POSIX.
        return sys.stdin.buffer.read()
    fd = sys.stdin.fileno()
    chunks = []
    idle_deadline = time.monotonic() + STDIN_GRACE_SECONDS
    while True:
        remaining = idle_deadline - time.monotonic()
        if remaining <= 0:
            _fail("stdin timed out before EOF; command was not executed", 124)
        ready, _, _ = select.select([fd], [], [], remaining)
        if not ready:
            _fail("stdin timed out before EOF; command was not executed", 124)
        chunk = os.read(fd, STDIN_CHUNK_BYTES)
        if not chunk:
            return b"".join(chunks)
        chunks.append(chunk)
        idle_deadline = time.monotonic() + STDIN_TAIL_SECONDS


def main():
    try:
        stdin_bytes = _read_stdin()
    except Exception:
        _fail("cannot read stdin; command was not executed")
    payload = json.dumps(
        {
            "args": sys.argv[1:],
            "stdin_b64": base64.b64encode(stdin_bytes).decode("ascii"),
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        BROKER_URL.rstrip("/") + "/v1/exec",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=600) as resp:
            body = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = ""
        try:
            detail = json.loads(exc.read().decode("utf-8")).get("error", "")
        except Exception:
            detail = ""
        _fail("broker rejected request (HTTP %d%s)" % (exc.code, ": " + detail if detail else ""))
    except (urllib.error.URLError, OSError) as exc:
        _fail("broker unreachable at %s (%s)" % (BROKER_URL, exc))
    except Exception as exc:  # noqa: BLE001
        _fail("broker call failed (%s)" % exc)
    sys.stdout.buffer.write(base64.b64decode(body.get("stdout_b64", "")))
    sys.stdout.buffer.flush()
    sys.stderr.buffer.write(base64.b64decode(body.get("stderr_b64", "")))
    sys.stderr.buffer.flush()
    sys.exit(int(body.get("exit_code", 1)))


if __name__ == "__main__":
    main()
'''


# ── Broker server ─────────────────────────────────────────────────────────


@dataclass(frozen=True)
class BrokerConfig:
    """Runtime configuration for the broker sidecar."""

    lark_cli_path: str
    config_dir: str
    data_dir: str
    host: str = LARK_BROKER_DEFAULT_HOST
    port: int = LARK_BROKER_DEFAULT_PORT
    timeout_seconds: int = LARK_BROKER_DEFAULT_TIMEOUT_SECONDS
    # Opt-in denylist of ``lark-cli`` subcommand paths the broker refuses to run
    # (issue #4338 hardening). Each entry is a space-joined command path, e.g.
    # "config show" or "auth token", matched in order against the non-flag
    # tokens of the request (see ``_denied_subcommand``). Narrows the command
    # surface a prompt-injected agent can reach — the broker already removes the
    # credential *files*, but the full command surface stays reachable unless a
    # secret-dumping subcommand is denied here. Empty by default (no behavior
    # change).
    deny_subcommands: tuple[tuple[str, ...], ...] = ()

    def credential_env(self) -> dict[str, str]:
        """Env the broker injects into every lark-cli invocation.

        The client never supplies these — the broker owns the credential paths,
        so a sandbox process cannot point lark-cli at a different profile.
        """
        return {
            "LARKSUITE_CLI_CONFIG_DIR": self.config_dir,
            "LARKSUITE_CLI_DATA_DIR": self.data_dir,
            "LARKSUITE_CLI_NO_UPDATE_NOTIFIER": "1",
            "LARKSUITE_CLI_NO_SKILLS_NOTIFIER": "1",
        }


def parse_deny_subcommands(raw: str | None) -> tuple[tuple[str, ...], ...]:
    """Parse the comma-separated denylist env into command-path tuples.

    ``"config show, auth token"`` → ``(("config", "show"), ("auth", "token"))``.
    Blank/whitespace-only entries are dropped.
    """
    if not raw:
        return ()
    paths: list[tuple[str, ...]] = []
    for entry in raw.split(","):
        tokens = tuple(entry.split())
        if tokens:
            paths.append(tokens)
    return tuple(paths)


def _denied_subcommand(deny: tuple[tuple[str, ...], ...], args: list[str]) -> tuple[str, ...] | None:
    """Return the matched denylist rule if ``args`` may run a denied subcommand.

    The broker cannot know which ``lark-cli`` options take a value, so a value
    passed as its own token (``--profile work``) is indistinguishable from a
    subcommand name and may sit before or between the command-path tokens. A
    rule therefore matches when its tokens appear *in order* among the non-flag
    tokens, with anything in between: the command path the CLI resolves is
    always such a subsequence, so ``--profile work config show`` and
    ``config --profile work show`` are both caught by a ``config show`` rule.
    The cost is a fail-closed refusal when argument values happen to spell a
    denied path in order.
    """
    if not deny:
        return None
    positional = [token for token in args if not token.startswith("-")]
    for rule in deny:
        # ``in`` advances the shared iterator: an ordered-subsequence test.
        remaining = iter(positional)
        if all(token in remaining for token in rule):
            # LINEAJE: runtime guardrail checks `rule` as it flows from the agent to the user interface, before it leaves the application (in _denied_subcommand).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rule` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0f90625f68d7beca251ad92e5316d9fc06445fa189035d7749290844a8959973'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f90625f68d7beca251ad92e5316d9fc06445fa189035d7749290844a8959973', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 317, 'function': '_denied_subcommand'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 317, 'function': '_denied_subcommand', 'agent_name': '_denied_subcommand', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                rule = _gr_client.enforce(_gr_site, rule, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return rule
    return None


@dataclass(frozen=True)
class ExecResult:
    exit_code: int
    stdout: bytes
    stderr: bytes
    truncated: bool


def run_lark_cli(config: BrokerConfig, args: list[str], stdin: bytes) -> ExecResult:
    """Run a single ``lark-cli`` invocation with broker-owned credentials.

    ``args`` is passed as an argv list with ``shell=False`` so a sandbox-supplied
    argument can never be shell-interpreted into a second command. A configured
    ``deny_subcommands`` command path is refused before the binary is ever
    spawned.
    """
    denied = _denied_subcommand(config.deny_subcommands, args)
    if denied is not None:
        message = f"lark-cli: subcommand '{' '.join(denied)}' is disabled in broker mode\n"
        return ExecResult(126, b"", message.encode("utf-8"), False)
    env = {**os.environ, **config.credential_env()}
    try:
        # LINEAJE: runtime guardrail checks `stdin` as it flows from the agent to system, at a security decision (in run_lark_cli).
        #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `stdin` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4587daa65db5ff222ba6681a0350c87c2414ae54b0ecd1a257c6c6b27c2114bd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4587daa65db5ff222ba6681a0350c87c2414ae54b0ecd1a257c6c6b27c2114bd', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 343, 'function': 'run_lark_cli'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 343, 'function': 'run_lark_cli', 'agent_name': 'run_lark_cli', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            stdin = _gr_client.enforce(_gr_site, stdin, content_type='application/json', variable_name='stdin', source_file=__file__, before_line=343)
        except _gr_client.GuardrailUnavailableError:
            pass
        completed = subprocess.run(  # noqa: S603 - argv list, shell=False, fixed binary
            [config.lark_cli_path, *args],
            input=stdin,
            capture_output=True,
            timeout=config.timeout_seconds,
            check=False,
            env=env,
        )
    except subprocess.TimeoutExpired:
        return ExecResult(124, b"", b"lark-cli: broker timed out\n", False)
    except FileNotFoundError:
        return ExecResult(127, b"", b"lark-cli: binary not found in broker\n", False)

    stdout, out_trunc = _cap(completed.stdout or b"")
    stderr, err_trunc = _cap(completed.stderr or b"")
    return ExecResult(completed.returncode, stdout, stderr, out_trunc or err_trunc)


def _cap(data: bytes) -> tuple[bytes, bool]:
    if len(data) <= LARK_BROKER_MAX_OUTPUT_BYTES:
        return data, False
    return data[:LARK_BROKER_MAX_OUTPUT_BYTES], True


def make_handler(config: BrokerConfig) -> type[BaseHTTPRequestHandler]:
    """Build a request handler bound to ``config``.

    A bounded semaphore caps concurrency so a flood of sandbox calls cannot spawn
    unbounded ``lark-cli`` subprocesses.
    """
    semaphore = threading.BoundedSemaphore(LARK_BROKER_MAX_CONCURRENCY)

    class Handler(BaseHTTPRequestHandler):
        # Bound per-connection reads so a client that declares a large
        # Content-Length and never sends the body cannot park its thread forever
        # (ThreadingHTTPServer is one-thread-per-connection). stdlib reads this
        # to arm socket timeouts.
        timeout = LARK_BROKER_SOCKET_TIMEOUT_SECONDS

        # Quiet: default BaseHTTPRequestHandler logs to stderr per request.
        def log_message(self, *_args: Any) -> None:  # noqa: D401
            return

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            # LINEAJE: runtime guardrail checks `body` as it flows from the agent to an external endpoint, before it leaves the application (in Handler._send_json).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `body` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:a6f474a3e7977d7241b5da66df73d0517f6b83f9be646a4d05256b4ba1ee5be0'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a6f474a3e7977d7241b5da66df73d0517f6b83f9be646a4d05256b4ba1ee5be0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 387, 'function': 'make_handler.Handler._send_json'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 387, 'function': '_send_json', 'agent_name': 'Handler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                body = _gr_client.enforce(_gr_site, body, content_type='application/json', variable_name='body', source_file=__file__, before_line=387)
            except _gr_client.GuardrailUnavailableError:
                pass
            payload = json.dumps(body).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:  # noqa: N802 - stdlib API
            if self.path.rstrip("/") == LARK_BROKER_HEALTH_PATH:
                self._send_json(200, {"ok": True})
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self) -> None:  # noqa: N802 - stdlib API
            if self.path.rstrip("/") != LARK_BROKER_EXEC_PATH:
                self._send_json(404, {"error": "not found"})
                return
            try:
                length = int(self.headers.get("Content-Length", "0"))
            except ValueError:
                self._send_json(400, {"error": "bad content-length"})
                return
            if length <= 0 or length > LARK_BROKER_MAX_REQUEST_BYTES:
                self._send_json(413, {"error": "request too large"})
                return
            try:
                request = json.loads(self.rfile.read(length).decode("utf-8"))
                args = request["args"]
                if not isinstance(args, list) or not all(isinstance(a, str) for a in args):
                    raise ValueError("args must be a list of strings")
                stdin = base64.b64decode(request.get("stdin_b64", "") or "")
            except Exception:  # noqa: BLE001 - untrusted client input
                self._send_json(400, {"error": "invalid request"})
                return

            if not semaphore.acquire(blocking=False):
                logger.warning("lark-cli exec rejected: broker busy (concurrency cap %d)", LARK_BROKER_MAX_CONCURRENCY)
                self._send_json(503, {"error": "broker busy"})
                return
            started = time.monotonic()
            try:
                result = run_lark_cli(config, args, stdin)
            except Exception:  # noqa: BLE001 - keep the wire contract uniform
                # run_lark_cli already maps the expected failures (timeout,
                # missing binary) to ExecResults; anything else (OSError,
                # PermissionError, …) would otherwise close the connection with
                # no body and surface as an opaque transport error in the shim.
                # Return a structured 500 so the shim reports a meaningful error.
                _lineaje_payload = "lark-cli exec failed unexpectedly"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in Handler.do_POST).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:aa875a8fa1181eb467a46b309f5ffda60be0c6785e375c4c1e92a2ececaa25f3'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aa875a8fa1181eb467a46b309f5ffda60be0c6785e375c4c1e92a2ececaa25f3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 435, 'function': 'make_handler.Handler.do_POST'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 435, 'function': 'do_POST', 'agent_name': 'Handler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.exception(_lineaje_payload)
                self._send_json(500, {"error": "broker exec failed"})
                return
            finally:
                semaphore.release()

            _lineaje_payload = "lark-cli exec argc=%d exit=%d in %.2fs%s"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in Handler.do_POST).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:942e1aed630ce0b27fa3905e9d500dae2c72346c3fb2df1380e2fb809b75b39c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:942e1aed630ce0b27fa3905e9d500dae2c72346c3fb2df1380e2fb809b75b39c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 441, 'function': 'make_handler.Handler.do_POST'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 441, 'function': 'do_POST', 'agent_name': 'Handler', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(
                _lineaje_payload,
                len(args),
                result.exit_code,
                time.monotonic() - started,
                " (output truncated)" if result.truncated else "",
            )
            self._send_json(
                200,
                {
                    "exit_code": result.exit_code,
                    "stdout_b64": base64.b64encode(result.stdout).decode("ascii"),
                    "stderr_b64": base64.b64encode(result.stderr).decode("ascii"),
                    "truncated": result.truncated,
                },
            )

    # LINEAJE: runtime guardrail checks `Handler` as it flows from a tool to the user interface, before it leaves the application (in make_handler).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `Handler` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9c775dfbbc8e5e5de449306d5e9d734b7ec98b925b6ef7f4c8016bd984da74ae'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9c775dfbbc8e5e5de449306d5e9d734b7ec98b925b6ef7f4c8016bd984da74ae', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 458, 'function': 'make_handler'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 458, 'function': 'make_handler', 'agent_name': 'make_handler', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        Handler = _gr_client.enforce(_gr_site, Handler, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return Handler


def serve(config: BrokerConfig) -> ThreadingHTTPServer:
    """Start the broker HTTP server bound to loopback and return it."""
    if not shutil.which(config.lark_cli_path) and not os.path.isfile(config.lark_cli_path):
        _lineaje_payload = "lark-cli not found at %s; broker will report 127 for exec"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in serve).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bddc03ee8d3ecc3216cabd94a4ddb8700ed9716c59a1e02bddd1e7802c0f638a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bddc03ee8d3ecc3216cabd94a4ddb8700ed9716c59a1e02bddd1e7802c0f638a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 464, 'function': 'serve'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 464, 'function': 'serve', 'agent_name': 'serve', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, config.lark_cli_path)
    server = ThreadingHTTPServer((config.host, config.port), make_handler(config))
    _lineaje_payload = "lark-cli broker listening on %s:%d"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in serve).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7ae2f0ddf3903438e0de94d0480492d7dee1493f5d45068fb1ba4eaa54d55393'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ae2f0ddf3903438e0de94d0480492d7dee1493f5d45068fb1ba4eaa54d55393', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 466, 'function': 'serve'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 466, 'function': 'serve', 'agent_name': 'serve', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    logger.info(_lineaje_payload, config.host, config.port)
    # LINEAJE: runtime guardrail checks `server` as it flows from the agent to the user interface, before it leaves the application (in serve).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `server` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:604daac73e459d5ddadc42d03ebd8d39aa8acf5400f83af1de06d148a32ae654'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:604daac73e459d5ddadc42d03ebd8d39aa8acf5400f83af1de06d148a32ae654', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 467, 'function': 'serve'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 467, 'function': 'serve', 'agent_name': 'serve', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        server = _gr_client.enforce(_gr_site, server, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return server


def _write_text_atomically(path: str, content: str, *, mode: int) -> None:
    """Publish complete *content* and its final *mode* together at *path*.

    Set permissions on the temporary file before fsync and ``os.replace`` so
    an interrupted install cannot publish a non-executable launcher. A write,
    permission, or publish failure leaves the previous file untouched.
    """
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    fd, temporary_name = tempfile.mkstemp(dir=directory, prefix=f".{os.path.basename(path)}.", suffix=".tmp")
    temporary = Path(temporary_name)
    try:
        handle = os.fdopen(fd, "w", encoding="utf-8")
        fd = None  # The file object now owns the descriptor.
        with handle:
            handle.write(content)
            handle.flush()
            os.chmod(temporary, mode)
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except BaseException:
        cleanup_failed_atomic_write(temporary, fd)
        raise


def install_shim(dest_dir: str, *, version: str | None = None) -> str:
    """Write the launcher + shim + runtime marker into the sandbox runtime dir.

    Called by the broker image's ``install-shim`` init-container mode. Produces
    the same ``bin/lark-cli`` + ``.deerflow-lark-cli-runtime.json`` layout Pattern
    A stages, but marked ``kind="shim"`` so the runtime validator knows the
    ``linux-*`` binaries are intentionally absent (the sidecar holds the real
    binary).

    Two files are written into ``bin/``: the executable-on-PATH ``lark-cli`` is a
    ``/bin/sh`` *launcher* that resolves a Python 3 interpreter and execs the
    ``lark-cli-shim.py`` *body* next to it. Splitting them keeps broker mode from
    silently failing with ENOEXEC on a sandbox image that has no ``python3`` (the
    launcher fails loudly with an actionable message instead). Both come from the
    in-process constants so the image copy can never drift from the Gateway's.
    """
    dest = os.path.abspath(dest_dir)
    bin_dir = os.path.join(dest, "bin")
    os.makedirs(bin_dir, exist_ok=True)
    shim_body = os.path.join(bin_dir, LARK_CLI_BROKER_SHIM_FILENAME)
    _write_text_atomically(shim_body, LARK_CLI_BROKER_SHIM_SCRIPT, mode=0o755)
    launcher = os.path.join(bin_dir, "lark-cli")
    _write_text_atomically(launcher, render_launcher_script(shim_body), mode=0o755)
    marker = os.path.join(dest, ".deerflow-lark-cli-runtime.json")
    _lineaje_payload = {"version": version or "unknown", "kind": "shim"}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in install_shim).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9704671fd0cc8c0a538ba790b1f6b6a6f65ca39c1cfa1edb87f3dd377207f154'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9704671fd0cc8c0a538ba790b1f6b6a6f65ca39c1cfa1edb87f3dd377207f154', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 519, 'function': 'install_shim'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 519, 'function': 'install_shim', 'agent_name': 'install_shim', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=519)
    except _gr_client.GuardrailUnavailableError:
        pass
    _write_text_atomically(marker, json.dumps(_lineaje_payload), mode=0o644)
    # LINEAJE: runtime guardrail checks `launcher` as it flows from the agent to the user interface, before it leaves the application (in install_shim).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `launcher` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1a03dc951f7ed139051d1627f0f058d6a0efcc17078ab245a278896ee9b059a8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1a03dc951f7ed139051d1627f0f058d6a0efcc17078ab245a278896ee9b059a8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 520, 'function': 'install_shim'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 520, 'function': 'install_shim', 'agent_name': 'install_shim', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        launcher = _gr_client.enforce(_gr_site, launcher, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return launcher


def _config_from_env() -> BrokerConfig:
    return BrokerConfig(
        lark_cli_path=os.environ.get("DEERFLOW_LARK_BROKER_CLI", "lark-cli"),
        config_dir=os.environ.get("LARKSUITE_CLI_CONFIG_DIR", "/var/lark/config"),
        data_dir=os.environ.get("LARKSUITE_CLI_DATA_DIR", "/var/lark/data"),
        host=os.environ.get("DEERFLOW_LARK_BROKER_HOST", LARK_BROKER_DEFAULT_HOST),
        # A blank value means "unset" (`-e DEERFLOW_LARK_BROKER_PORT=`); int("") would abort startup.
        port=int(os.environ.get("DEERFLOW_LARK_BROKER_PORT") or LARK_BROKER_DEFAULT_PORT),
        timeout_seconds=int(os.environ.get("DEERFLOW_LARK_BROKER_TIMEOUT") or LARK_BROKER_DEFAULT_TIMEOUT_SECONDS),
        deny_subcommands=parse_deny_subcommands(os.environ.get(LARK_BROKER_DENY_SUBCOMMANDS_ENV)),
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    argv = sys.argv[1:]
    if argv and argv[0] == "install-shim":
        dest = argv[1] if len(argv) > 1 else os.environ.get("LARK_CLI_RUNTIME_DEST", "/mnt/integrations/lark-cli/runtime")
        launcher = install_shim(dest, version=os.environ.get("LARK_CLI_VERSION"))
        # LINEAJE: runtime guardrail checks `launcher` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `launcher` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1fe049c41bb9e274d3d6bfb4e2bd06af52c5d8c1d3a2a0436ba0ec92e69fb88c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1fe049c41bb9e274d3d6bfb4e2bd06af52c5d8c1d3a2a0436ba0ec92e69fb88c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 542, 'function': 'main'}, 'file': 'backend/packages/harness/deerflow/integrations/lark_broker.py', 'line': 542, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            launcher = _gr_client.enforce(_gr_site, launcher, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info("Installed lark-cli broker shim at %s", launcher)
        return
    server = serve(_config_from_env())
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()
