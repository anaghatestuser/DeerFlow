"""Explicit JSON file criteria through the public acceptance entry point."""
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
import os
import shlex
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from deerflow.subagents.acceptance_checks import check_acceptance_criteria, parse_file_criterion


@pytest.mark.parametrize("sandbox_id", ["local", "local:thread-1"])
@pytest.mark.parametrize("content", [b"{}", b"{invalid", None])
def test_local_json_rechecks_revoked_sandbox_grant(tmp_path, monkeypatch, sandbox_id, content):
    """Retained sandbox IDs do not retain grants; revocation prevents file reads and syntax verdicts."""
    from deerflow.authz.rbac import RbacAuthorizationProvider
    from deerflow.config.authorization_config import AuthorizationConfig

    config = SimpleNamespace(authorization=AuthorizationConfig(enabled=True))
    provider = RbacAuthorizationProvider(roles={"user": {"sandbox": {"allow": "*"}}})
    monkeypatch.setattr("deerflow.config.get_app_config", lambda: config)
    monkeypatch.setattr("deerflow.authz.sandbox_authz.resolve_authorization_provider", lambda config: provider)
    runtime = SimpleNamespace(
        state={"sandbox": {"sandbox_id": sandbox_id}},
        context={"thread_id": "thread-1", "user_id": "user-1", "user_role": "user"},
    )
    if content is not None:
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to a file, before it is written to disk (in test_local_json_rechecks_revoked_sandbox_grant).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:50381561c915eaf44393eb3e513bbd9f7ac18965ab7a6a2466216ce83b511c1b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:50381561c915eaf44393eb3e513bbd9f7ac18965ab7a6a2466216ce83b511c1b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 32, 'function': 'test_local_json_rechecks_revoked_sandbox_grant'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 32, 'function': 'test_local_json_rechecks_revoked_sandbox_grant', 'agent_name': 'test_local_json_rechecks_revoked_sandbox_grant', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=32)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "report.json").write_bytes(content)
    criterion = "file:report.json json-valid"

    def check():
        return check_acceptance_criteria([criterion], runtime=runtime, thread_data={"workspace_path": str(tmp_path)})

    assert check()["leaves"][0]["checked"] is True
    provider = RbacAuthorizationProvider(roles={"user": {"sandbox": {"allow": []}}})
    open_file = Mock(wraps=os.open)
    monkeypatch.setattr(os, "open", open_file)
    verdict = check()
    open_file.assert_not_called()
    assert (verdict["leaves"][0]["checked"], verdict["leaves"][0]["holds"]) == (False, False)
    assert verdict["unchecked"] == [criterion]
    assert runtime.state["sandbox"]["sandbox_id"] == sandbox_id

    provider = RbacAuthorizationProvider(roles={"user": {"sandbox": {"allow": "*"}}})
    restored = check()["leaves"][0]
    assert (restored["checked"], restored["holds"]) == (True, content == b"{}")
    if content is None:
        open_file.assert_not_called()
    else:
        open_file.assert_called_once()


def test_json_file_is_checked_explicitly(tmp_path):
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    _lineaje_payload = b'{"items": [1, true, null]}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_json_file_is_checked_explicitly).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:51f7ff3638970d8721be430ed59144b588984c16bbf6fbf712cc678a1f856425'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:51f7ff3638970d8721be430ed59144b588984c16bbf6fbf712cc678a1f856425', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 60, 'function': 'test_json_file_is_checked_explicitly'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 60, 'function': 'test_json_file_is_checked_explicitly', 'agent_name': 'test_json_file_is_checked_explicitly', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=60)
    except _gr_client.GuardrailUnavailableError:
        pass
    (workspace / "report.json").write_bytes(_lineaje_payload)
    runtime = SimpleNamespace(state={"sandbox": {"sandbox_id": "local"}})
    criterion = "file:report.json json-valid"
    verdict = check_acceptance_criteria([criterion], runtime=runtime, thread_data={"workspace_path": str(workspace)})

    assert parse_file_criterion(criterion) == ("file_json_valid", "report.json")
    assert verdict["leaves"][0]["checked"] is True
    assert verdict["leaves"][0]["holds"] is True
    assert verdict["all_hold"] is True


@pytest.mark.parametrize("content", [b"NaN", b"Infinity", b"-Infinity", b'{"value": NaN}'])
def test_nonstandard_constants_do_not_hold(tmp_path, content):
    # LINEAJE: runtime guardrail checks `content` as it flows from the agent to a file, before it is written to disk (in test_nonstandard_constants_do_not_hold).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f048c31bc53bfb51b4ed54f23d954bda35b85a21d7dafe2f4418f9f19a13b204'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f048c31bc53bfb51b4ed54f23d954bda35b85a21d7dafe2f4418f9f19a13b204', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 73, 'function': 'test_nonstandard_constants_do_not_hold'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 73, 'function': 'test_nonstandard_constants_do_not_hold', 'agent_name': 'test_nonstandard_constants_do_not_hold', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=73)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "report.json").write_bytes(content)
    verdict = check_acceptance_criteria(
        ["file:report.json json-valid"],
        runtime=SimpleNamespace(state={"sandbox": {"sandbox_id": "local"}}),
        thread_data={"workspace_path": str(tmp_path)},
    )
    assert (verdict["leaves"][0]["checked"], verdict["leaves"][0]["holds"]) == (True, False)


@pytest.fixture
def remote_sandbox(tmp_path, monkeypatch):
    if sys.platform != "linux":
        pytest.skip("Requires Linux sandbox tools")

    class ShellSandbox:
        transform = staticmethod(lambda output: output)
        before_read = staticmethod(lambda: None)

        def execute_command(self, command, **kwargs):
            assert kwargs["env"]
            args = shlex.split(command)
            if "json-read" in args:
                self.before_read()
            prefix = "/mnt/user-data/workspace"
            args = [str(tmp_path) + arg[len(prefix) :] if arg == prefix or arg.startswith(prefix + "/") else arg for arg in args]
            # LINEAJE: runtime guardrail checks `args` as it flows from the agent to system, at a security decision (in ShellSandbox.execute_command).
            #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `args` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:3ac793ebaf698ac4f1c50aca7fd393977c516cbf13c1c3e7869153b5249a3562'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3ac793ebaf698ac4f1c50aca7fd393977c516cbf13c1c3e7869153b5249a3562', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 98, 'function': 'remote_sandbox.ShellSandbox.execute_command'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 98, 'function': 'execute_command', 'agent_name': 'ShellSandbox', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                args = _gr_client.enforce(_gr_site, args, content_type='application/json', variable_name='args', source_file=__file__, before_line=98)
            except _gr_client.GuardrailUnavailableError:
                pass
            output = subprocess.run(args, capture_output=True, text=True, check=True, timeout=15).stdout
            return self.transform(output)

        def read_file(self, *args, **kwargs):
            pytest.fail("JSON acceptance must not fall back to unbounded full-content reads")

    sandbox = ShellSandbox()
    monkeypatch.setattr("deerflow.sandbox.tools.ensure_sandbox_initialized", lambda runtime=None: sandbox)
    # LINEAJE: runtime guardrail checks `sandbox` as it flows from the agent to the user interface, before it leaves the application (in remote_sandbox).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `sandbox` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4cb318f2d9a795d11234bdfc75f18b7a3358fb77614132e1c5f4b75203863117'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4cb318f2d9a795d11234bdfc75f18b7a3358fb77614132e1c5f4b75203863117', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 106, 'function': 'remote_sandbox'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 106, 'function': 'remote_sandbox', 'agent_name': 'remote_sandbox', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        sandbox = _gr_client.enforce(_gr_site, sandbox, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return sandbox


def test_remote_complete_json_is_checked(tmp_path, remote_sandbox):
    _lineaje_payload = b'{"ok": true}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remote_complete_json_is_checked).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bb78f1c88454d78e8ea56d60e26d8707fd0e33e29e352e751d4cb0bec892b6f0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bb78f1c88454d78e8ea56d60e26d8707fd0e33e29e352e751d4cb0bec892b6f0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 110, 'function': 'test_remote_complete_json_is_checked'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 110, 'function': 'test_remote_complete_json_is_checked', 'agent_name': 'test_remote_complete_json_is_checked', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=110)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "report.json").write_bytes(_lineaje_payload)
    verdict = check_acceptance_criteria(["file:report.json json-valid"], runtime=SimpleNamespace(state=None), thread_data={"workspace_path": str(tmp_path)})
    assert verdict["all_hold"] is True


@pytest.fixture(params=["local", "remote"])
def check_file(request, tmp_path):
    remote = request.param == "remote"
    if remote:
        request.getfixturevalue("remote_sandbox")
    runtime = SimpleNamespace(state=None if remote else {"sandbox": {"sandbox_id": "local"}})

    def check(content, *, criterion="file:report.json json-valid", **kwargs):
        if content is not None:
            # LINEAJE: runtime guardrail checks `content` as it flows from the agent to a file, before it is written to disk (in check).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8dbdd9d34efd18ce22e9aa95f30d98fa0f542c12598786df813fab54c2460f5f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8dbdd9d34efd18ce22e9aa95f30d98fa0f542c12598786df813fab54c2460f5f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 124, 'function': 'check_file.check'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 124, 'function': 'check', 'agent_name': 'check', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=124)
            except _gr_client.GuardrailUnavailableError:
                pass
            (tmp_path / "report.json").write_bytes(content)
        return check_acceptance_criteria([criterion], runtime=runtime, thread_data={"workspace_path": str(tmp_path)}, **kwargs)

    # LINEAJE: runtime guardrail checks `check` as it flows from the agent to the user interface, before it leaves the application (in check_file).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `check` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f4cd0593ca141cc73a0cd0a3286a6f49e4b7052fb7e14264d0e0fa93abd86e06'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f4cd0593ca141cc73a0cd0a3286a6f49e4b7052fb7e14264d0e0fa93abd86e06', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 127, 'function': 'check_file'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 127, 'function': 'check_file', 'agent_name': 'check_file', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        check = _gr_client.enforce(_gr_site, check, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return check


@pytest.mark.parametrize("content", [b"{}", b"[]", b"null", b"true", b"42", b'"text"', b'{"x":1,"x":2}', b"1e400", b"9" * 5000, ' {"城市":"深圳"}\r\n'.encode()])
def test_valid_json_syntax(check_file, content):
    assert check_file(content)["all_hold"] is True


@pytest.mark.parametrize("content", [b"", b"  \r\n", b"{", b'{"a":}', b"[1,]", b"{} {}", b"//comment\n{}", b"\xff", b"\xef\xbb\xbf{}", b"NaN", b"Infinity", b"-Infinity", b'"a\x00b"'])
def test_invalid_complete_json_does_not_hold(check_file, content):
    verdict = check_file(content)
    assert (verdict["leaves"][0]["checked"], verdict["leaves"][0]["holds"]) == (True, False)
    assert verdict["unchecked"] == []


@pytest.mark.parametrize(("size", "checked", "holds"), [(49_999, True, True), (50_000, True, True), (50_001, False, False)])
def test_byte_limit(check_file, size, checked, holds):
    verdict = check_file(b'"' + b"x" * (size - 2) + b'"')
    assert (verdict["leaves"][0]["checked"], verdict["leaves"][0]["holds"]) == (checked, holds)


def test_multibyte_content_counts_bytes(check_file):
    verdict = check_file(('"' + "中" * 16_667 + '"').encode())
    assert verdict["leaves"][0]["checked"] is False


def test_missing_file_is_negative(check_file):
    verdict = check_file(None)
    assert (verdict["leaves"][0]["checked"], verdict["leaves"][0]["holds"]) == (True, False)


def test_parser_depth_limit_is_uncertain(check_file):
    # CPython 3.12's C parser limit differs from the boundary set by sys.setrecursionlimit.
    verdict = check_file(b"[" * 20_000 + b"0" + b"]" * 20_000)
    assert verdict["leaves"][0]["checked"] is False
    assert "resource limit" in verdict["leaves"][0]["detail"]


@pytest.mark.parametrize("size", [None, 1, 3])
def test_unknown_size_or_incomplete_read_is_uncertain(check_file, size):
    verdict = check_file(b"{}", size_prober=lambda *args: size)
    assert verdict["leaves"][0]["checked"] is False


def test_growth_past_limit_is_uncertain(check_file):
    verdict = check_file(b"{}" + b" " * 60_000, size_prober=lambda *args: 2)
    assert verdict["leaves"][0]["checked"] is False


@pytest.mark.parametrize("path", ["../outside.json", "/mnt/user-data/uploads/report.json", "/mnt/user-data/workspace/../../other/report.json"])
def test_out_of_scope_is_uncertain(check_file, path):
    verdict = check_file(b"{}", criterion=f"file:{path} json-valid")
    assert verdict["leaves"][0]["checked"] is False
    assert "outside" in verdict["leaves"][0]["detail"]


def test_missing_thread_context_is_uncertain():
    verdict = check_acceptance_criteria(["file:report.json json-valid"])
    assert verdict["leaves"][0]["checked"] is False


def test_directory_is_uncertain(check_file, tmp_path):
    (tmp_path / "report.json").mkdir()
    assert check_file(None)["leaves"][0]["checked"] is False


@pytest.mark.skipif(os.name == "nt", reason="Requires POSIX symlinks")
def test_symlink_escape_is_uncertain(check_file, tmp_path):
    outside = tmp_path.parent / "outside.json"
    _lineaje_payload = b"{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_symlink_escape_is_uncertain).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:61790e4c089bbdbe276559a0ffc47205ff0bb82a5feabcef824e3c9f441641b0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:61790e4c089bbdbe276559a0ffc47205ff0bb82a5feabcef824e3c9f441641b0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 196, 'function': 'test_symlink_escape_is_uncertain'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 196, 'function': 'test_symlink_escape_is_uncertain', 'agent_name': 'test_symlink_escape_is_uncertain', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=196)
    except _gr_client.GuardrailUnavailableError:
        pass
    outside.write_bytes(_lineaje_payload)
    (tmp_path / "report.json").symlink_to(outside)
    assert check_file(None)["leaves"][0]["checked"] is False


@pytest.mark.skipif(os.name == "nt", reason="Requires POSIX FIFOs")
def test_fifo_is_uncertain_without_opening(check_file, tmp_path):
    os.mkfifo(tmp_path / "report.json")
    assert check_file(None)["leaves"][0]["checked"] is False


def test_remote_incomplete_transport_is_uncertain(tmp_path, remote_sandbox):
    _lineaje_payload = b"{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remote_incomplete_transport_is_uncertain).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d065bbb407c3e02caf22811383c9f6c6d97906a3c67b6a0a39890c92fa23b14e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d065bbb407c3e02caf22811383c9f6c6d97906a3c67b6a0a39890c92fa23b14e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 208, 'function': 'test_remote_incomplete_transport_is_uncertain'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 208, 'function': 'test_remote_incomplete_transport_is_uncertain', 'agent_name': 'test_remote_incomplete_transport_is_uncertain', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=208)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "report.json").write_bytes(_lineaje_payload)
    remote_sandbox.transform = lambda text: text[:-4] if text.startswith("JSON\n") else text
    verdict = check_acceptance_criteria(["file:report.json json-valid"], runtime=SimpleNamespace(state=None), thread_data={"workspace_path": str(tmp_path)})
    assert verdict["leaves"][0]["checked"] is False


@pytest.mark.parametrize("output", ["Error: permission denied", "JSON\n!invalid!\nEND\n", "JSON\ne30=\nEND\n", "JSON\n" + base64.b64encode(b"{}\n001").decode() + "\nEND\n"])
def test_remote_failed_read_is_not_invalid_json(tmp_path, remote_sandbox, output):
    _lineaje_payload = b"{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remote_failed_read_is_not_invalid_json).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8349e085eb3b40678ce3be10964664bc7aefe1cb15da871070c5537bd8abb593'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8349e085eb3b40678ce3be10964664bc7aefe1cb15da871070c5537bd8abb593', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 216, 'function': 'test_remote_failed_read_is_not_invalid_json'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 216, 'function': 'test_remote_failed_read_is_not_invalid_json', 'agent_name': 'test_remote_failed_read_is_not_invalid_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=216)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "report.json").write_bytes(_lineaje_payload)
    remote_sandbox.transform = lambda text: output if text.startswith("JSON\n") else text
    verdict = check_acceptance_criteria(["file:report.json json-valid"], runtime=SimpleNamespace(state=None), thread_data={"workspace_path": str(tmp_path)})
    assert verdict["leaves"][0]["checked"] is False


def test_local_permission_failure_is_uncertain(tmp_path, monkeypatch):
    _lineaje_payload = b"{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_local_permission_failure_is_uncertain).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:92f8196c29da67e95b0e990ca3febfede1783d2b0481bb818fe012172b167dc2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:92f8196c29da67e95b0e990ca3febfede1783d2b0481bb818fe012172b167dc2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 223, 'function': 'test_local_permission_failure_is_uncertain'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 223, 'function': 'test_local_permission_failure_is_uncertain', 'agent_name': 'test_local_permission_failure_is_uncertain', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=223)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "report.json").write_bytes(_lineaje_payload)

    def denied(*args, **kwargs):
        raise PermissionError("denied")

    monkeypatch.setattr(os, "open", denied)
    verdict = check_acceptance_criteria(["file:report.json json-valid"], runtime=SimpleNamespace(state={"sandbox": {"sandbox_id": "local"}}), thread_data={"workspace_path": str(tmp_path)})
    assert verdict["leaves"][0]["checked"] is False


@pytest.mark.parametrize("criterion", ["file:report.json exists", "file:report.json non-empty", "file_written:report.json"])
def test_json_extension_does_not_change_old_rules(check_file, criterion):
    verdict = check_file(b"not JSON", criterion=criterion, content_reader=lambda *args: "not JSON")
    assert verdict["all_hold"] is True


@pytest.mark.parametrize("criterion", ["file:report.json JSON-VALID", "FILE:report.json jſon-valid", "file:/mnt/user-data/workspace/report.json json-valid"])
def test_normalized_spellings_use_same_json_family(check_file, criterion):
    verdict = check_file(b"{}", criterion=criterion)
    assert verdict["all_hold"] is True
    assert verdict["leaves"][0]["family"] == "file_json_valid"


def test_remote_oversize_does_not_read_content(tmp_path, remote_sandbox):
    _lineaje_payload = b" " * 50_001
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remote_oversize_does_not_read_content).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:20fc482dac75781535a25f3bf74528a429d108b295d671e0e76b1599ffcbfd7e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:20fc482dac75781535a25f3bf74528a429d108b295d671e0e76b1599ffcbfd7e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 247, 'function': 'test_remote_oversize_does_not_read_content'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 247, 'function': 'test_remote_oversize_does_not_read_content', 'agent_name': 'test_remote_oversize_does_not_read_content', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=247)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "report.json").write_bytes(_lineaje_payload)
    remote_sandbox.before_read = lambda: pytest.fail("Oversize files must not have their content read")
    verdict = check_acceptance_criteria(["file:report.json json-valid"], runtime=SimpleNamespace(state=None), thread_data={"workspace_path": str(tmp_path)})
    assert verdict["leaves"][0]["checked"] is False


def test_remote_file_grows_after_size_probe(tmp_path, remote_sandbox):
    path = tmp_path / "report.json"
    _lineaje_payload = b"{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remote_file_grows_after_size_probe).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:759b0d55c9949be0ad4606ba7898a35e5bd46f0efb22b571277994b874d792db'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:759b0d55c9949be0ad4606ba7898a35e5bd46f0efb22b571277994b874d792db', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 255, 'function': 'test_remote_file_grows_after_size_probe'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 255, 'function': 'test_remote_file_grows_after_size_probe', 'agent_name': 'test_remote_file_grows_after_size_probe', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=255)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(_lineaje_payload)
    remote_sandbox.before_read = lambda: path.write_bytes(b"{}" + b" " * 100_000)
    verdict = check_acceptance_criteria(["file:report.json json-valid"], runtime=SimpleNamespace(state=None), thread_data={"workspace_path": str(tmp_path)})
    assert verdict["leaves"][0]["checked"] is False


@pytest.mark.skipif(os.name == "nt" or os.geteuid() == 0, reason="Requires non-root POSIX permissions")
def test_remote_permission_denied_is_uncertain(tmp_path, remote_sandbox):
    path = tmp_path / "report.json"
    _lineaje_payload = b"{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remote_permission_denied_is_uncertain).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0c2d9d48c6d99235fba25493c387965aca76e60e5561259995b8606663e563d4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0c2d9d48c6d99235fba25493c387965aca76e60e5561259995b8606663e563d4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 264, 'function': 'test_remote_permission_denied_is_uncertain'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 264, 'function': 'test_remote_permission_denied_is_uncertain', 'agent_name': 'test_remote_permission_denied_is_uncertain', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=264)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_bytes(_lineaje_payload)
    path.chmod(0)
    try:
        verdict = check_acceptance_criteria(["file:report.json json-valid"], runtime=SimpleNamespace(state=None), thread_data={"workspace_path": str(tmp_path)})
        assert verdict["leaves"][0]["checked"] is False
    finally:
        path.chmod(0o600)


@pytest.mark.skipif(os.name == "nt" or os.geteuid() == 0, reason="Requires non-root POSIX permissions")
@pytest.mark.parametrize(("before_read", "exists"), [(False, True), (False, False), (True, True)])
def test_remote_inaccessible_parent_is_uncertain(tmp_path, remote_sandbox, before_read, exists):
    parent = tmp_path / "locked"
    nested = parent / "nested"
    nested.mkdir(parents=True)
    if exists:
        _lineaje_payload = b"{}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remote_inaccessible_parent_is_uncertain).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:61a9ae8836a45c3733697b191385c980f1c8b7f499b6f4d581e81ecadce0400b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:61a9ae8836a45c3733697b191385c980f1c8b7f499b6f4d581e81ecadce0400b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 280, 'function': 'test_remote_inaccessible_parent_is_uncertain'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 280, 'function': 'test_remote_inaccessible_parent_is_uncertain', 'agent_name': 'test_remote_inaccessible_parent_is_uncertain', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=280)
        except _gr_client.GuardrailUnavailableError:
            pass
        (nested / "report.json").write_bytes(_lineaje_payload)
    if before_read:
        remote_sandbox.before_read = lambda: parent.chmod(0)
    else:
        parent.chmod(0)
    try:
        verdict = check_acceptance_criteria(
            ["file:locked/nested/report.json json-valid"],
            runtime=SimpleNamespace(state=None),
            thread_data={"workspace_path": str(tmp_path)},
        )
        assert (verdict["leaves"][0]["checked"], verdict["leaves"][0]["holds"]) == (False, False)
    finally:
        parent.chmod(0o700)


@pytest.mark.parametrize("path", ["missing/report.json", "missing/nested/report.json"])
def test_remote_missing_parent_is_negative(tmp_path, remote_sandbox, path):
    verdict = check_acceptance_criteria([f"file:{path} json-valid"], runtime=SimpleNamespace(state=None), thread_data={"workspace_path": str(tmp_path)})
    assert (verdict["leaves"][0]["checked"], verdict["leaves"][0]["holds"]) == (True, False)


@pytest.mark.parametrize("target", ["missing", "outside"])
def test_remote_missing_file_through_symlink_is_uncertain(tmp_path, remote_sandbox, target):
    destination = tmp_path / target if target == "missing" else tmp_path.parent
    (tmp_path / "link").symlink_to(destination, target_is_directory=True)
    verdict = check_acceptance_criteria(["file:link/report.json json-valid"], runtime=SimpleNamespace(state=None), thread_data={"workspace_path": str(tmp_path)})
    assert verdict["leaves"][0]["checked"] is False


def test_remote_special_filename_is_literal(tmp_path, remote_sandbox):
    filename = "report '; echo bad; #.json"
    _lineaje_payload = b"{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_remote_special_filename_is_literal).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:00b4269057cf421fc0eb1f8b0d83cd69cf7e6e83aaa638263ae2da8a1f450ba8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:00b4269057cf421fc0eb1f8b0d83cd69cf7e6e83aaa638263ae2da8a1f450ba8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_json_acceptance.py', 'line': 312, 'function': 'test_remote_special_filename_is_literal'}, 'file': 'backend/tests/test_json_acceptance.py', 'line': 312, 'function': 'test_remote_special_filename_is_literal', 'agent_name': 'test_remote_special_filename_is_literal', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=312)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / filename).write_bytes(_lineaje_payload)
    verdict = check_acceptance_criteria([f"file:{filename} json-valid"], runtime=SimpleNamespace(state=None), thread_data={"workspace_path": str(tmp_path)})
    assert verdict["all_hold"] is True
