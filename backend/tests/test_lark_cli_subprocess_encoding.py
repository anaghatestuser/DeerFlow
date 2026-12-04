"""Every capture of ``lark-cli`` / npm output decodes as UTF-8, not the locale.

``lark-cli`` is a native binary shipped through the ``@larksuite/cli`` npm
package (``bin`` is the Node wrapper ``scripts/run.js``, which ``execFileSync``es
the downloaded binary), and npm writes its own output as UTF-8. Both therefore
put UTF-8 bytes on the pipe regardless of the host's ANSI code page. Decoding
those bytes with ``locale.getencoding()`` -- cp936 on a Chinese Windows host,
cp1252 on a Western one -- silently corrupts every non-ASCII field the CLI
returns (a CJK ``userName`` from ``auth status --json``, a document title) and
can kill the pipe reader thread, which surfaces as ``stdout is None`` rather
than as an exception.

The tests drive the real functions with a stand-in CLI that emits non-ASCII
UTF-8, and force the locale decoding path without depending on the host code
page: the module's ``subprocess.run`` reference is wrapped so a text-mode call
that names no codec is decoded with one that mangles UTF-8, while a call that
pins its own ``encoding`` is passed through untouched. That reproduces the
behaviour of the pre-fix call sites on a cp936/cp1252 host even when the test
host itself is UTF-8.

The Windows SID lookup is a separate capture in the same module: ``whoami``
writes the account name in the console's ANSI code page rather than UTF-8, so a
pinned UTF-8 decode still needs an ``errors`` policy. Only the SID (ASCII) and
the CSV delimiters are used, but a strict decode kills the pipe reader thread
and turns ``stdout`` into ``None`` before the SID can be read.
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


import json
import os
import stat
import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest

from deerflow.config import paths as paths_module
from deerflow.config.paths import Paths
from deerflow.integrations import lark_cli

# A code page that cannot represent the payload below and is not UTF-8.
MANGLING_CODEPAGE = "cp1252"

EXPECTED_USER = "\u5f20\u4f1f"  # 张伟
EXPECTED_TITLE = "\u5b63\u5ea6\u590d\u76d8"  # 季度复盘
EXPECTED_VERSION = "lark-cli v1.0.65 \u5f20\u4f1f"  # the CLI's --version payload

_FAKE_CLI_BODY = f"""\
import json
import os
import sys

if "--version" in sys.argv[1:]:
    os.write(1, {EXPECTED_VERSION!r}.encode("utf-8"))
    raise SystemExit(0)

payload = {{
    "userName": {EXPECTED_USER!r},
    "title": {EXPECTED_TITLE!r},
    "verification_url": "https://open.feishu.cn/verify",
}}
os.write(1, json.dumps(payload, ensure_ascii=False).encode("utf-8"))
"""


@pytest.fixture
def fake_cli(tmp_path: Path) -> tuple[list[str], str]:
    """A stand-in CLI emitting UTF-8 non-ASCII JSON, as argv and as a path.

    The interpreter path can contain non-ASCII characters (a checkout under a
    CJK directory), so the Windows shim is written in the ANSI code page that
    ``cmd.exe`` itself uses to read a ``.cmd`` file; otherwise the shim cannot
    find its own interpreter. The Python body is always UTF-8.
    """
    body = textwrap.dedent(_FAKE_CLI_BODY)
    script = tmp_path / "fake_lark_cli.py"
    # LINEAJE: runtime guardrail checks `body` as it flows from the agent to a file, before it is written to disk (in fake_cli).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `body` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0a90c789659ace8a8721e19d31c38682f78e42f44068b9fb0597d60995fb62b1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0a90c789659ace8a8721e19d31c38682f78e42f44068b9fb0597d60995fb62b1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_subprocess_encoding.py', 'line': 81, 'function': 'fake_cli'}, 'file': 'backend/tests/test_lark_cli_subprocess_encoding.py', 'line': 81, 'function': 'fake_cli', 'agent_name': 'fake_cli', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        body = _gr_client.enforce(_gr_site, body, content_type='application/json', variable_name='body', source_file=__file__, before_line=81)
    except _gr_client.GuardrailUnavailableError:
        pass
    script.write_text(body, encoding="utf-8")
    argv = [sys.executable, str(script)]

    if os.name != "nt":
        script.chmod(script.stat().st_mode | stat.S_IEXEC)
        launcher = tmp_path / "lark-cli"
        _lineaje_payload = f"#!{sys.executable}\n{body}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in fake_cli).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:56486ac7b0da66f9066751ab128d72496a00e08349747444dfa4ee380f199c7b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:56486ac7b0da66f9066751ab128d72496a00e08349747444dfa4ee380f199c7b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_subprocess_encoding.py', 'line': 87, 'function': 'fake_cli'}, 'file': 'backend/tests/test_lark_cli_subprocess_encoding.py', 'line': 87, 'function': 'fake_cli', 'agent_name': 'fake_cli', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=87)
        except _gr_client.GuardrailUnavailableError:
            pass
        launcher.write_text(_lineaje_payload, encoding="utf-8")
        launcher.chmod(launcher.stat().st_mode | stat.S_IEXEC)
        return argv, str(launcher)

    launcher = tmp_path / "lark-cli.cmd"
    _lineaje_payload = f'@echo off\r\n"{sys.executable}" "{script}" %*\r\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in fake_cli).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:17b037873e9e374b5ddb6534cd7db82965d22478c06f958e1ff62eb2fe3ab429'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:17b037873e9e374b5ddb6534cd7db82965d22478c06f958e1ff62eb2fe3ab429', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_subprocess_encoding.py', 'line': 92, 'function': 'fake_cli'}, 'file': 'backend/tests/test_lark_cli_subprocess_encoding.py', 'line': 92, 'function': 'fake_cli', 'agent_name': 'fake_cli', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=92)
    except _gr_client.GuardrailUnavailableError:
        pass
    launcher.write_text(_lineaje_payload, encoding="mbcs")
    return argv, str(launcher)


@pytest.fixture
def locale_decoding(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make ``lark_cli`` capture text the way a non-UTF-8 host code page would.

    A call that names its own codec is passed through untouched, so a pinned
    ``encoding="utf-8"`` still wins; a text-mode call that names none is decoded
    with a code page that cannot represent non-ASCII -- exactly what happens on
    cp936/cp1252 when the locale supplies the codec. Emulating it here keeps
    these tests meaningful on a host (or CI runner) whose own locale is UTF-8,
    where the unpatched flip would otherwise pass on the pre-fix code too.

    ``locale.getencoding`` is deliberately not patched: ``lark_cli`` never calls
    it, so pinning it would document a redirection that does not happen.
    """
    real_run = subprocess.run

    def locale_run(*args, **kwargs):
        if (kwargs.get("text") or kwargs.get("universal_newlines")) and "encoding" not in kwargs:
            kwargs["encoding"] = MANGLING_CODEPAGE
            kwargs["errors"] = "replace"
        return real_run(*args, **kwargs)

    monkeypatch.setattr(lark_cli.subprocess, "run", locale_run)


@pytest.fixture(autouse=True)
def isolated_paths(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Keep the suite off the live runtime home.

    ``_run_lark_cli_json`` and ``probe_lark_auth`` reach
    ``ensure_lark_cli_credential_tree`` through the global ``get_paths()``
    singleton, so without this every run would create and harden a real
    ``<cwd>/.deer-flow/users/alice/integrations/lark-cli/{config,data}`` tree --
    the same directory a live deployment keeps real per-user Lark credentials
    in -- in whatever directory pytest runs from. The sibling
    ``test_lark_cli_integration.py`` isolates it the same way.
    """
    monkeypatch.setattr(paths_module, "_paths", Paths(base_dir=tmp_path / "home"))


def test_run_lark_cli_json_decodes_utf8_output_regardless_of_locale(fake_cli, locale_decoding: None) -> None:
    """``_run_lark_cli_json`` must return the CLI's non-ASCII fields intact."""
    argv, _launcher = fake_cli

    data = lark_cli._run_lark_cli_json([*argv, "auth", "status", "--json"], user_id="alice", timeout=20)

    assert data["userName"] == EXPECTED_USER
    assert data["title"] == EXPECTED_TITLE


def test_probe_lark_auth_decodes_utf8_user_name(fake_cli, locale_decoding: None, monkeypatch: pytest.MonkeyPatch) -> None:
    """The frequently-polled status probe reports the real CJK account name."""
    _argv, launcher = fake_cli
    monkeypatch.setattr(lark_cli, "_resolve_lark_cli_path", lambda: launcher)
    monkeypatch.setattr(lark_cli, "read_lark_app_config", lambda _user_id: {"configured": True})

    probe = lark_cli.probe_lark_auth("alice")

    assert probe.status == "authenticated"
    assert probe.user == EXPECTED_USER


def test_probe_lark_cli_at_path_decodes_utf8_version_output(fake_cli, locale_decoding: None) -> None:
    """The probe's reported version keeps a non-ASCII byte intact.

    Asserting only ``available``/``error`` would not guard the pin: the probe
    returns ``available=True, version=output or None`` for any non-empty output
    with a zero exit code, so a mojibake version string still passes. Naming the
    expected text is what fails on the unpinned call site.
    """
    _argv, launcher = fake_cli

    probe = lark_cli._probe_lark_cli_at_path(launcher)

    assert probe.available is True
    assert probe.error is None
    assert probe.version == EXPECTED_VERSION


def test_unpinned_capture_corrupts_the_same_output(fake_cli) -> None:
    """Control: without the pin, the locale decode corrupts the payload.

    Asserted directly so the failure mode stays documented on hosts whose own
    locale happens to be UTF-8 (where this records that the pin is what keeps
    the decode correct elsewhere rather than re-testing the corruption).
    """
    argv, _launcher = fake_cli

    # LINEAJE: runtime guardrail checks `argv` as it flows from the agent to system, at a security decision (in test_unpinned_capture_corrupts_the_same_output).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `argv` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c95a18bbb14a9eca93b19b04cc375bfefb1b2c8bffc5e00851e789103f0dc612'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c95a18bbb14a9eca93b19b04cc375bfefb1b2c8bffc5e00851e789103f0dc612', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_lark_cli_subprocess_encoding.py', 'line': 184, 'function': 'test_unpinned_capture_corrupts_the_same_output'}, 'file': 'backend/tests/test_lark_cli_subprocess_encoding.py', 'line': 184, 'function': 'test_unpinned_capture_corrupts_the_same_output', 'agent_name': 'test_unpinned_capture_corrupts_the_same_output', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        argv = _gr_client.enforce(_gr_site, argv, content_type='application/json', variable_name='argv', source_file=__file__, before_line=184)
    except _gr_client.GuardrailUnavailableError:
        pass
    unpinned = subprocess.run(argv, check=False, capture_output=True, text=True)
    raw = unpinned.stdout or ""
    if raw.strip() and json.loads(raw)["userName"] == EXPECTED_USER:
        # A UTF-8 host locale: the locale decode happens to be correct here.
        return
    assert EXPECTED_USER not in raw


def test_windows_sid_resolution_tolerates_non_utf8_account_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The Windows credential-tree walk keeps its SID when the account name is CJK.

    ``whoami /user /fo csv /nh`` prints ``"<domain>\\<user>","<sid>"`` with the
    account name in the console's ANSI code page (the bytes below are a GBK user
    name). A text-mode capture that names no codec is decoded with the
    interpreter's encoding; on a UTF-8-mode host the strict decode raises inside
    subprocess's reader thread and ``stdout`` comes back as ``None``.
    ``ensure_lark_cli_credential_tree`` then fails with ``AttributeError`` before
    it can harden any credential directory. The SID itself is ASCII, so replacing
    the undecodable account name is enough to keep the CSV parse intact.
    """
    raw = b'"DESKTOP-ABC\\\xb5\xca\xd7\xd3","S-1-5-21-1-2-3-1001"\r\n'
    expected_sid = "S-1-5-21-1-2-3-1001"

    def ansi_whoami(_argv, **kwargs):
        if kwargs.get("text") or kwargs.get("universal_newlines"):
            encoding = kwargs.get("encoding")
            if encoding is None:
                # Emulate the reader thread dying on a strict locale decode.
                return SimpleNamespace(returncode=0, stdout=None, stderr="")
            stdout = raw.decode(encoding, kwargs.get("errors") or "strict")
        else:
            stdout = raw
        return SimpleNamespace(returncode=0, stdout=stdout, stderr="")

    # Control: without an errors policy this capture really does lose stdout.
    assert ansi_whoami(["whoami"], text=True).stdout is None

    monkeypatch.setattr(lark_cli.subprocess, "run", ansi_whoami)
    assert lark_cli._resolve_current_user_sid() == expected_sid
