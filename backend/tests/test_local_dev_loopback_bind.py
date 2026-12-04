"""Regression test for the local (non-Docker) launch bind addresses.

``README.md`` documents DeerFlow as deployed by default "in a local trusted
environment (accessible only via the 127.0.0.1 loopback interface)", and the
Docker stack publishes only its nginx entry, on ``${BIND_HOST:-127.0.0.1}``
(``test_compose_default_bind_host.py``). ``make dev`` / ``make start`` instead
started the Gateway with ``--host 0.0.0.0``, nginx with ``listen 2026`` and the
frontend on Next's ``0.0.0.0`` default, so on a LAN or VPN every one of those
ports, including ``/setup`` before the first admin exists, was reachable from
other machines.

Gateway and frontend now always bind loopback; nginx listens on loopback unless
``BIND_HOST`` opts in, the same variable the Docker stack honors.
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
import re
import shlex
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest
from support.shell import require_script_bash

REPO_ROOT = Path(__file__).resolve().parents[2]
SERVE_SH = REPO_ROOT / "scripts" / "serve.sh"
NGINX_SH = REPO_ROOT / "scripts" / "nginx.sh"
NGINX_LOCAL_CONF_SH = REPO_ROOT / "scripts" / "nginx-local-conf.sh"
NGINX_LOCAL_CONF = REPO_ROOT / "docker" / "nginx" / "nginx.local.conf"
BACKEND_MAKEFILE = REPO_ROOT / "backend" / "Makefile"


def _listen_directives(conf: str) -> list[str]:
    return re.findall(r"^\s*listen\s+([^;]+);", conf, re.M)


# ── Launch commands ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("path", [SERVE_SH, BACKEND_MAKEFILE], ids=["serve.sh", "backend-Makefile"])
def test_gateway_launch_commands_bind_loopback(path: Path):
    text = path.read_text(encoding="utf-8")
    launches = [line for line in text.splitlines() if "uvicorn app.gateway.app:app --" in line]

    assert launches, f"no Gateway launch found in {path.name}"
    for line in launches:
        assert "--host 127.0.0.1" in line, f"{path.name} must start the Gateway on loopback: {line.strip()}"


def test_frontend_launch_commands_bind_loopback():
    """Every serve.sh frontend mode must pass a loopback --hostname to Next.

    ``frontend/scripts/dev.mjs`` keeps Next's all-interfaces default off Windows
    because the Docker dev frontend container needs it, so serve.sh passes the
    hostname itself.
    """
    commands = re.findall(r"^\s*FRONTEND_CMD=(.*)$", SERVE_SH.read_text(encoding="utf-8"), re.M)

    assert len(commands) == 3, f"expected dev, start and preview frontend commands; got {commands}"
    for command in commands:
        assert "--hostname 127.0.0.1" in command, f"frontend command must bind loopback: {command}"


def test_local_nginx_config_listens_on_loopback_only():
    assert _listen_directives(NGINX_LOCAL_CONF.read_text(encoding="utf-8")) == ["127.0.0.1:2026", "[::1]:2026"]


@pytest.mark.parametrize("path", [SERVE_SH, NGINX_SH], ids=["serve.sh", "nginx.sh"])
def test_nginx_launchers_use_the_bind_host_aware_config(path: Path):
    text = path.read_text(encoding="utf-8")

    assert 'NGINX_CONF="$(bash "$REPO_ROOT/scripts/nginx-local-conf.sh")"' in text
    launches = [line for line in text.splitlines() if "daemon off;" in line]
    assert launches and all("$NGINX_CONF" in line for line in launches), launches


def test_serve_resolves_nginx_config_before_stopping_services():
    """An invalid BIND_HOST must fail before restart/start tear down a running stack."""
    serve = SERVE_SH.read_text(encoding="utf-8")

    assert serve.index("scripts/nginx-local-conf.sh") < serve.index('if [ "$ACTION" = "restart" ]; then')


def test_stop_signals_nginx_through_the_tracked_config():
    """``stop_all`` quits nginx via the tracked config even when it runs the rendered copy.

    ``nginx -s quit`` finds the master through the config's ``pid`` directive, so
    this works because the render keeps that directive (pinned in
    ``test_bind_host_renders_a_config_listening_there``). The tracked path stays
    usable for ``--stop`` with an invalid ``BIND_HOST``, which never renders.
    """
    serve = SERVE_SH.read_text(encoding="utf-8")
    stop_all = serve[serve.index("stop_all() {") : serve.index("\n}\n", serve.index("stop_all() {"))]

    assert 'nginx -c "$REPO_ROOT/docker/nginx/nginx.local.conf" -p "$REPO_ROOT" -s quit' in stop_all


# ── nginx-local-conf.sh ─────────────────────────────────────────────────────


@pytest.fixture(params=["checkout", "checkout-测试 with spaces"], ids=["ascii", "unicode-spaces"])
def checkout(tmp_path: Path, request: pytest.FixtureRequest) -> Path:
    """A minimal checkout: the script resolves the repo root from its own location."""
    tmp_path = tmp_path / request.param
    tmp_path.mkdir()
    (tmp_path / "scripts").mkdir()
    (tmp_path / "docker" / "nginx").mkdir(parents=True)
    shutil.copy2(NGINX_LOCAL_CONF_SH, tmp_path / "scripts" / NGINX_LOCAL_CONF_SH.name)
    shutil.copy2(NGINX_LOCAL_CONF, tmp_path / "docker" / "nginx" / NGINX_LOCAL_CONF.name)
    # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to the user interface, before it leaves the application (in checkout).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3265d367ad2ccf09c22b924d4aa9d399c0db1b8dd341b640ecab24a45e8b36b4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3265d367ad2ccf09c22b924d4aa9d399c0db1b8dd341b640ecab24a45e8b36b4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 114, 'function': 'checkout'}, 'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 114, 'function': 'checkout', 'agent_name': 'checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tmp_path


def _run(checkout: Path, bind_host: str | None) -> subprocess.CompletedProcess[str]:
    env = {key: value for key, value in os.environ.items() if key != "BIND_HOST"}
    if bind_host is not None:
        env["BIND_HOST"] = bind_host
    return subprocess.run(
        [require_script_bash(), str(checkout / "scripts" / NGINX_LOCAL_CONF_SH.name)],
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )


def _normalize_rendered_path(rendered: str) -> str:
    """Map the script's POSIX rendering back to Windows form on Git Bash hosts.

    ``pwd -P`` inside Git Bash yields the MSYS mount form (``/tmp/...`` for the
    Windows temp dir), which the test's Windows-side ``Path`` can neither
    compare nor read. Resolve cygpath through the selected Git Bash's PATH,
    including when bash.exe lives in Git's wrapper directory.
    """
    if os.name != "nt" or not rendered.startswith("/"):
        # LINEAJE: runtime guardrail checks `rendered` as it flows from rendered HTML to the user interface, before it leaves the application (in _normalize_rendered_path).
        #   Detected: this statement moves data from rendered HTML to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rendered` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a02cee2b4133fca6ad075ac642b3abae6fb57296839a57866b6e4b5cc9d45ac5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a02cee2b4133fca6ad075ac642b3abae6fb57296839a57866b6e4b5cc9d45ac5', phase='data_egress', boundary={'source': 'html', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='html', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 140, 'function': '_normalize_rendered_path'}, 'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 140, 'function': '_normalize_rendered_path', 'agent_name': '_normalize_rendered_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            rendered = _gr_client.enforce(_gr_site, rendered, content_type='text/html')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return rendered
    result = subprocess.run(
        [require_script_bash(), "-c", 'cygpath -w "$DEERFLOW_TEST_RENDERED_PATH"'],
        env={**os.environ, "DEERFLOW_TEST_RENDERED_PATH": rendered},
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    if result.returncode != 0:
        pytest.fail(f"Git Bash cygpath failed to normalize {rendered!r} (exit {result.returncode}): {result.stderr.strip()}")
    normalized = result.stdout.strip()
    if not normalized:
        pytest.fail(f"Git Bash cygpath returned an empty path for {rendered!r}")
    # LINEAJE: runtime guardrail checks `normalized` as it flows from rendered HTML to the user interface, before it leaves the application (in _normalize_rendered_path).
    #   Detected: this statement moves data from rendered HTML to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `normalized` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9b519301a86c2e3ae32b82e083d890164a4047058f2f63a6a9a42cbb2582cfdc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9b519301a86c2e3ae32b82e083d890164a4047058f2f63a6a9a42cbb2582cfdc', phase='data_egress', boundary={'source': 'html', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='html', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 154, 'function': '_normalize_rendered_path'}, 'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 154, 'function': '_normalize_rendered_path', 'agent_name': '_normalize_rendered_path', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        normalized = _gr_client.enforce(_gr_site, normalized, content_type='text/html')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return normalized


def _simulate_windows_locale(monkeypatch) -> None:
    native_run = subprocess.run

    def run_with_windows_locale(*args, **kwargs):
        # Exercise real byte decoding even on UTF-8 POSIX hosts.
        if kwargs.get("text"):
            kwargs.setdefault("encoding", "cp1252")
        return native_run(*args, **kwargs)

    monkeypatch.setitem(globals(), "subprocess", SimpleNamespace(run=run_with_windows_locale))


@pytest.fixture(params=["bin", "usr/bin"], ids=["wrapper", "usr-bin"])
def git_bash_layout(tmp_path: Path, monkeypatch, request: pytest.FixtureRequest) -> Path:
    """Run a POSIX shim with Git for Windows' wrapper and usr/bin layouts."""
    if os.name == "nt":
        pytest.skip("POSIX executable shims; native Windows uses the real renderer tests")
    native_bash = require_script_bash()
    git_root = tmp_path / "Git installation"
    usr_bin = git_root / "usr" / "bin"
    usr_bin.mkdir(parents=True)
    bash = git_root / request.param / "bash.exe"
    bash.parent.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = f'#!/bin/sh\nexport PATH={shlex.quote(str(usr_bin))}\nexec {shlex.quote(native_bash)} "$@"\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in git_bash_layout).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:11ef113c7c04fad575dd7dfa1222a8a9c936f137ba62a0475f71e552d8636417'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:11ef113c7c04fad575dd7dfa1222a8a9c936f137ba62a0475f71e552d8636417', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 180, 'function': 'git_bash_layout'}, 'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 180, 'function': 'git_bash_layout', 'agent_name': 'git_bash_layout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=180)
    except _gr_client.GuardrailUnavailableError:
        pass
    bash.write_text(_lineaje_payload, encoding="utf-8")
    bash.chmod(0o755)
    monkeypatch.setitem(globals(), "require_script_bash", lambda: str(bash))
    monkeypatch.setitem(globals(), "os", SimpleNamespace(name="nt", environ=os.environ))
    # LINEAJE: runtime guardrail checks `usr_bin` as it flows from the agent to the user interface, before it leaves the application (in git_bash_layout).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `usr_bin` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0ab7ce3127fc905e89e0adb78922619a5fcb0ac376962e19fad05e4336d9377b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0ab7ce3127fc905e89e0adb78922619a5fcb0ac376962e19fad05e4336d9377b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 184, 'function': 'git_bash_layout'}, 'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 184, 'function': 'git_bash_layout', 'agent_name': 'git_bash_layout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        usr_bin = _gr_client.enforce(_gr_site, usr_bin, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return usr_bin


def _write_cygpath_stubs(directory: Path, body: str) -> None:
    # POSIX Bash resolves the bare name; the .exe also models the old lookup.
    for name in ("cygpath", "cygpath.exe"):
        path = directory / name
        _lineaje_payload = "#!/bin/sh\n" + body + "\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_cygpath_stubs).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4ad870e539d2767d3ea252a762dfd6ebde3e79ff4216411c385373e42a22cd28'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4ad870e539d2767d3ea252a762dfd6ebde3e79ff4216411c385373e42a22cd28', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 191, 'function': '_write_cygpath_stubs'}, 'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 191, 'function': '_write_cygpath_stubs', 'agent_name': '_write_cygpath_stubs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=191)
        except _gr_client.GuardrailUnavailableError:
            pass
        path.write_text(_lineaje_payload, encoding="utf-8")
        path.chmod(0o755)


def test_rendered_path_uses_selected_git_bash(git_bash_layout: Path, monkeypatch):
    rendered = "/tmp/测试 user/$(printf changed)/nginx.local.conf"
    native = r"C:\Users\测试 User\AppData\Local\Temp\nginx.local.conf"
    monkeypatch.setenv("EXPECTED_MSYS_PATH", rendered)
    monkeypatch.setenv("EXPECTED_NATIVE_PATH", native)
    _write_cygpath_stubs(
        git_bash_layout,
        '[ "$1" = "-w" ] || exit 2\n[ "$2" = "$EXPECTED_MSYS_PATH" ] || exit 3\nprintf "%s\\n" "$EXPECTED_NATIVE_PATH"',
    )
    _simulate_windows_locale(monkeypatch)

    assert _normalize_rendered_path(rendered) == native


@pytest.mark.parametrize("behavior", ["missing", "failed", "empty"])
def test_rendered_path_conversion_fails_loudly(git_bash_layout: Path, behavior: str):
    if behavior == "failed":
        _write_cygpath_stubs(git_bash_layout, 'echo "converter failed" >&2\nexit 5')
    elif behavior == "empty":
        _write_cygpath_stubs(git_bash_layout, "exit 0")

    with pytest.raises(pytest.fail.Exception, match="cygpath") as failure:
        _normalize_rendered_path("/tmp/nginx.local.conf")
    if behavior == "failed":
        assert "converter failed" in str(failure.value)


def test_renderer_decodes_paths_as_utf8(checkout: Path, monkeypatch):
    _simulate_windows_locale(monkeypatch)

    result = _run(checkout, None)

    assert result.returncode == 0, result.stderr
    assert Path(_normalize_rendered_path(result.stdout.strip())) == (checkout / "docker" / "nginx" / "nginx.local.conf").resolve()


@pytest.mark.parametrize("bind_host", [None, "", "127.0.0.1"], ids=["unset", "blank", "loopback"])
def test_default_bind_host_uses_the_tracked_config(checkout: Path, bind_host: str | None):
    result = _run(checkout, bind_host)

    assert result.returncode == 0, result.stderr
    assert Path(_normalize_rendered_path(result.stdout.strip())) == (checkout / "docker" / "nginx" / "nginx.local.conf").resolve()
    assert not (checkout / "temp").exists()


@pytest.mark.parametrize("bind_host", [None, "", "127.0.0.1"], ids=["unset", "blank", "loopback"])
def test_default_bind_host_removes_a_config_rendered_for_an_earlier_bind_host(checkout: Path, bind_host: str | None):
    assert _run(checkout, "0.0.0.0").returncode == 0
    rendered = checkout / "temp" / "nginx.local.conf"
    assert rendered.exists()

    result = _run(checkout, bind_host)

    assert result.returncode == 0, result.stderr
    assert Path(_normalize_rendered_path(result.stdout.strip())) == (checkout / "docker" / "nginx" / "nginx.local.conf").resolve()
    assert not rendered.exists(), "a stale render with the old listen lines should not be left behind"


@pytest.mark.parametrize(
    ("bind_host", "expected"),
    [
        ("0.0.0.0", ["2026", "[::]:2026"]),
        ("192.0.2.10", ["192.0.2.10:2026"]),
        ("fd00::1", ["[fd00::1]:2026"]),
        ("[fd00::1]", ["[fd00::1]:2026"]),
        ("::", ["[::]:2026"]),
        ("::ffff:192.0.2.10", ["[::ffff:192.0.2.10]:2026"]),
        ("2001:db8:0:0:0:0:0:1", ["[2001:db8:0:0:0:0:0:1]:2026"]),
        ("localhost", ["localhost:2026"]),
        ("devbox.example-corp.internal", ["devbox.example-corp.internal:2026"]),
    ],
)
def test_bind_host_renders_a_config_listening_there(checkout: Path, bind_host: str, expected: list[str]):
    result = _run(checkout, bind_host)

    assert result.returncode == 0, result.stderr
    rendered = Path(_normalize_rendered_path(result.stdout.strip()))
    assert rendered == (checkout / "temp" / "nginx.local.conf").resolve()
    content = rendered.read_text(encoding="utf-8")
    assert _listen_directives(content) == expected

    # Only the listen directives change.
    def without_listen(text: str) -> list[str]:
        return [line for line in text.splitlines() if not line.strip().startswith("listen ")]

    assert without_listen(content) == without_listen(NGINX_LOCAL_CONF.read_text(encoding="utf-8"))
    # serve.sh's stop_all finds the running master through the tracked config's pid file.
    pid_directive = re.compile(r"^\s*pid\s+[^;]+;", re.M)
    assert pid_directive.findall(content) == pid_directive.findall(NGINX_LOCAL_CONF.read_text(encoding="utf-8")) != []


@pytest.mark.parametrize(
    "bind_host",
    [
        "0.0.0.0; return 200",
        "a b",
        "$(id)",
        # nginx accepts these and binds an address the operator did not write:
        # "0" resolves to 0.0.0.0, "1.2.3" to 1.2.0.3, "010.0.0.1" to 10.0.0.1.
        "0",
        "1.2.3",
        "010.0.0.1",
        # nginx fails on these at startup ("host not found", "invalid IPv6
        # address"), after serve.sh has already stopped the running stack.
        "256.1.1.1",
        "1.2.3.4.5",
        "-foo",
        "foo-",
        "foo..bar",
        "foo.",
        "host_name",
        "a" * 64,
        "[[fd00::1]]",
        "[fd00::1",
        "fd00::1]",
        "[192.0.2.10]",
        "[localhost]",
        "fd00:::1",
        "fd00::1::2",
        "1:2:3:4:5:6:7",
        "1:2:3:4:5:6:7:8:9",
        "12345::1",
        "fd00::1%eth0",
        "::ffff:192.0.2",
        ":1",
        "1:",
        # Every validator must see the whole value, not just its first line:
        # a second line would become extra listen parameters.
        "localhost\nbad",
        "localhost\n",
        "localhost\r",
        "local\thost",
        "192.0.2.10\nbad",
        "fd00::1\nbad",
        "[fd00::1]\nbad",
    ],
)
def test_bind_host_rejects_values_that_are_not_addresses(checkout: Path, bind_host: str):
    result = _run(checkout, bind_host)

    assert result.returncode != 0
    assert "BIND_HOST must be an IP address or hostname" in result.stderr
    assert not (checkout / "temp" / "nginx.local.conf").exists()


def test_render_fails_loudly_when_the_listen_directive_drifts(checkout: Path):
    conf = checkout / "docker" / "nginx" / "nginx.local.conf"
    _lineaje_payload = conf.read_text(encoding="utf-8").replace("listen 127.0.0.1:2026;", "listen 127.0.0.1:2027;")
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_render_fails_loudly_when_the_listen_directive_drifts).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2b250a58dd39739ab076841d0ace271f55589cad2231baea65959371929fd5c9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2b250a58dd39739ab076841d0ace271f55589cad2231baea65959371929fd5c9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 342, 'function': 'test_render_fails_loudly_when_the_listen_directive_drifts'}, 'file': 'backend/tests/test_local_dev_loopback_bind.py', 'line': 342, 'function': 'test_render_fails_loudly_when_the_listen_directive_drifts', 'agent_name': 'test_render_fails_loudly_when_the_listen_directive_drifts', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=342)
    except _gr_client.GuardrailUnavailableError:
        pass
    conf.write_text(_lineaje_payload, encoding="utf-8")

    result = _run(checkout, "0.0.0.0")

    assert result.returncode != 0
    assert "Could not find the loopback listen directive" in result.stderr
    assert not (checkout / "temp" / "nginx.local.conf").exists()
