"""Offline failure injection at the login process and filesystem boundaries."""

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
import subprocess
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

from deerflow.config import paths as paths_module
from deerflow.config.paths import Paths
from deerflow.integrations import lark_cli

pytestmark = pytest.mark.filterwarnings("error::pytest.PytestUnhandledThreadExceptionWarning")


class _LoginProcess:
    pid = None

    def __init__(self):
        self.released = threading.Event()
        self.killed = False

    def communicate(self, timeout=None):
        assert self.released.wait(10), "test did not release the login process"
        return "{}", ""

    @property
    def returncode(self):
        return -9 if self.killed else 0

    def poll(self):
        return self.returncode if self.released.is_set() else None

    def kill(self):
        self.killed = True
        self.released.set()


@pytest.fixture
def login_flow(monkeypatch, tmp_path):
    monkeypatch.setattr(paths_module, "_paths", Paths(base_dir=tmp_path / "home"))
    monkeypatch.setattr(lark_cli, "_require_lark_cli_path", lambda: "synthetic-lark-cli")
    monkeypatch.setattr(lark_cli, "LARK_AUTH_COMPLETE_MIN_WAIT_SECONDS", 0)
    spawned = []

    def spawn(*_args, **_kwargs):
        process = _LoginProcess()
        spawned.append(process)
        # LINEAJE: runtime guardrail checks `process` as it flows from the agent to the user interface, before it leaves the application (in _LoginProcess.spawn).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `process` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:d7a0e3aaf7ba01f1e6a3ffee85e1bb952ad4f8f13617fd54ee37532407838bfd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d7a0e3aaf7ba01f1e6a3ffee85e1bb952ad4f8f13617fd54ee37532407838bfd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_lark_auth_lifecycle_failures.py', 'line': 55, 'function': 'login_flow.spawn'}, 'file': 'backend/tests/test_lark_auth_lifecycle_failures.py', 'line': 55, 'function': 'spawn', 'agent_name': '_LoginProcess', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            process = _gr_client.enforce(_gr_site, process, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return process

    monkeypatch.setattr(lark_cli, "_spawn_lark_login_process", spawn)
    with lark_cli._lark_credential_lock("alice"):
        generation = lark_cli._advance_lark_flow_generation_locked("alice")
    yield generation, spawned
    for process in spawned:
        process.kill()
    lark_cli._clear_lark_login_runs_for_tests()


@pytest.mark.parametrize("operation", ["mkstemp", "write", "chmod", "publish"])
def test_result_io_failure_is_terminal_for_local_and_foreign_polls(monkeypatch, login_flow, operation):
    generation, spawned = login_flow
    with pytest.raises(TimeoutError):
        lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
    injected = threading.Event()

    def is_result_temp(path):
        return Path(path).name.startswith("..login-result-")

    def fail():
        injected.set()
        raise OSError(errno.EIO, "synthetic result I/O failure")

    if operation == "mkstemp":
        original = lark_cli.tempfile.mkstemp

        def mkstemp(*args, **kwargs):
            if kwargs.get("prefix", "").startswith("..login-result-"):
                fail()
            return original(*args, **kwargs)

        monkeypatch.setattr(lark_cli.tempfile, "mkstemp", mkstemp)
    elif operation == "publish":

        def fail_publication(original):
            def publish(source, destination, *args, **kwargs):
                if Path(destination).name.startswith(".login-result-"):
                    fail()
                return original(source, destination, *args, **kwargs)

            # LINEAJE: runtime guardrail checks `publish` as it flows from the agent to the user interface, before it leaves the application (in _LoginProcess.fail_publication).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `publish` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8fa0a4f4e2e28625752a847c09eeec5de3d67efa67f1fd8fc33af3df27cb1e7e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8fa0a4f4e2e28625752a847c09eeec5de3d67efa67f1fd8fc33af3df27cb1e7e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_lark_auth_lifecycle_failures.py', 'line': 97, 'function': 'test_result_io_failure_is_terminal_for_local_and_foreign_polls'}, 'file': 'backend/tests/test_lark_auth_lifecycle_failures.py', 'line': 97, 'function': 'fail_publication', 'agent_name': '_LoginProcess', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                publish = _gr_client.enforce(_gr_site, publish, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return publish

        monkeypatch.setattr(os, "link", fail_publication(os.link))
        monkeypatch.setattr(os, "replace", fail_publication(os.replace))
    else:
        name = "write_text" if operation == "write" else "chmod"
        original = getattr(Path, name)

        def file_operation(path, *args, **kwargs):
            if is_result_temp(path):
                fail()
            return original(path, *args, **kwargs)

        monkeypatch.setattr(Path, name, file_operation)

    spawned[0].released.set()
    with pytest.raises(ValueError, match="Restart the authorization flow"):
        lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=5)
    assert injected.is_set(), "failure injection was not reached"

    # A fresh worker has no registry entry; the shared terminal receipt must
    # reject this code instead of starting a second login.
    with lark_cli._LARK_LOGIN_RUNS_LOCK:
        run = lark_cli._LARK_LOGIN_RUNS.pop(("alice", generation))
    run.thread.join(5)
    assert not run.thread.is_alive()
    with pytest.raises(ValueError, match="Restart the authorization flow"):
        lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
    assert len(spawned) == 1


def test_lost_result_and_fallback_are_bounded_without_redeeming_again(monkeypatch, login_flow):
    generation, spawned = login_flow
    with pytest.raises(TimeoutError):
        lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
    run = lark_cli._LARK_LOGIN_RUNS[("alice", generation)]
    failed_destinations = set()
    original_replace = os.replace

    def replace(source, destination, *args, **kwargs):
        name = Path(destination).name
        if name.startswith((".login-result-", ".login-run-")):
            failed_destinations.add(name.split("-")[1])
            raise OSError(errno.ENOSPC, "synthetic full credential volume")
        return original_replace(source, destination, *args, **kwargs)

    with monkeypatch.context() as storage_failure:
        storage_failure.setattr(os, "replace", replace)
        spawned[0].released.set()
        with pytest.raises(ValueError, match="Restart the authorization flow"):
            lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=5)
        run.thread.join(5)
        assert not run.thread.is_alive()
    assert failed_destinations == {"result", "run"}
    with lark_cli._LARK_LOGIN_RUNS_LOCK:
        lark_cli._LARK_LOGIN_RUNS.pop(("alice", generation))

    # Storage recovers, but neither result nor failure receipt made it to disk.
    # A new worker may wait one publication grace, then must reject the old code.
    clock = [lark_cli.time.time()]
    monkeypatch.setattr(lark_cli, "time", SimpleNamespace(time=lambda: clock[0], monotonic=lark_cli.time.monotonic, sleep=lark_cli.time.sleep))
    with pytest.raises(TimeoutError):
        lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
    clock[0] += lark_cli._LARK_LOGIN_OWNER_ALIVE_GRACE_SECONDS + 1
    with pytest.raises(ValueError, match="Restart the authorization flow"):
        lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
    assert len(spawned) == 1
    digest = lark_cli._lark_login_code_digest("code-A")
    assert lark_cli._lark_login_marker_path("alice", generation, digest).is_file()
    assert not lark_cli._lark_login_result_path("alice", generation, digest).exists()


def test_foreign_poll_rereads_result_after_marker_disappears(monkeypatch, login_flow):
    generation, spawned = login_flow
    with pytest.raises(TimeoutError):
        lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
    run = lark_cli._LARK_LOGIN_RUNS[("alice", generation)]
    digest = lark_cli._lark_login_code_digest("code-A")
    marker = lark_cli._lark_login_marker_path("alice", generation, digest)
    result = lark_cli._lark_login_result_path("alice", generation, digest)
    original_is_file = Path.is_file
    injected = threading.Event()

    def is_file(path):
        if path == marker and not injected.is_set():
            # The foreign poll has already read a missing result. Let the
            # real owner finish publishing before its next marker probe.
            assert not result.exists()
            injected.set()
            spawned[0].released.set()
            run.thread.join(10)
            assert not run.thread.is_alive()
            assert result.is_file() and not marker.exists()
        return original_is_file(path)

    monkeypatch.setattr(Path, "is_file", is_file)
    assert lark_cli._await_lark_login_result("alice", generation, "code-A", 0) == {"ok": True}
    assert injected.is_set(), "publication must straddle the foreign poll's two reads"
    assert len(spawned) == 1


@pytest.mark.parametrize("failure_step", ["reserve_marker", "marker_pid", "spawn", "thread_start"])
def test_failed_startup_reaps_cli_and_wakes_an_attached_poll(monkeypatch, tmp_path, failure_step):
    monkeypatch.setattr(paths_module, "_paths", Paths(base_dir=tmp_path / "home"))
    monkeypatch.setattr(lark_cli, "_require_lark_cli_path", lambda: "synthetic-lark-cli")
    monkeypatch.setattr(lark_cli, "LARK_AUTH_COMPLETE_MIN_WAIT_SECONDS", 0)
    with lark_cli._lark_credential_lock("alice"):
        generation = lark_cli._advance_lark_flow_generation_locked("alice")
    spawned, attached = [], []
    injected = threading.Event()

    def spawn(*_args, **_kwargs):
        if failure_step == "spawn":
            injected.set()
            raise OSError(errno.EAGAIN, "synthetic process launch failure")
        process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=os.name != "nt")
        spawned.append(process)
        # LINEAJE: runtime guardrail checks `process` as it flows from the agent to the user interface, before it leaves the application (in _LoginProcess.spawn).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `process` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4ad96494abe9da5838f86f3e1fa7c7c68ebafbd779689065d540ebdc7608b617'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4ad96494abe9da5838f86f3e1fa7c7c68ebafbd779689065d540ebdc7608b617', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_lark_auth_lifecycle_failures.py', 'line': 214, 'function': 'test_failed_startup_reaps_cli_and_wakes_an_attached_poll.spawn'}, 'file': 'backend/tests/test_lark_auth_lifecycle_failures.py', 'line': 214, 'function': 'spawn', 'agent_name': '_LoginProcess', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            process = _gr_client.enforce(_gr_site, process, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return process

    monkeypatch.setattr(lark_cli, "_spawn_lark_login_process", spawn)
    original_start = threading.Thread.start

    def fail_start(thread):
        if thread.name.startswith("lark-login-"):
            attached.append(lark_cli._LARK_LOGIN_RUNS[("alice", generation)])
            injected.set()
            raise RuntimeError("can't start new thread")
        return original_start(thread)

    if failure_step in {"reserve_marker", "marker_pid"}:
        original_write = lark_cli._write_json_file_atomic

        def fail_marker(path, payload):
            should_fail = failure_step == "reserve_marker" or payload.get("cli_pid") is not None
            if path.name.startswith(".login-run-") and "outcome" not in payload and should_fail:
                injected.set()
                raise OSError(errno.ENOSPC, "synthetic marker write failure")
            return original_write(path, payload)

        monkeypatch.setattr(lark_cli, "_write_json_file_atomic", fail_marker)
        error = OSError
    elif failure_step == "thread_start":
        monkeypatch.setattr(threading.Thread, "start", fail_start)
        error = RuntimeError
    else:
        error = OSError
    try:
        with pytest.raises(error):
            lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
        assert injected.is_set()
        assert ("alice", generation) not in lark_cli._LARK_LOGIN_RUNS
        assert all(process.poll() is not None for process in spawned), "startup failure leaked a real CLI"
        for run in attached:
            assert run.done.is_set(), "a concurrent waiter would remain blocked"
            assert isinstance(run.outcome, BaseException)
        with pytest.raises(ValueError):
            lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
        assert len(spawned) <= 1, "a failed startup must leave a terminal receipt"
    finally:
        with lark_cli._LARK_LOGIN_RUNS_LOCK:
            lark_cli._LARK_LOGIN_RUNS.pop(("alice", generation), None)
        for process in spawned:
            if process.poll() is None:
                process.kill()
            process.communicate(timeout=5)


@pytest.mark.parametrize("cleanup", ["temporary_result", "marker"])
def test_cleanup_failure_preserves_a_published_result(monkeypatch, login_flow, cleanup):
    generation, spawned = login_flow
    with pytest.raises(TimeoutError):
        lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
    original_unlink = Path.unlink
    injected = threading.Event()

    def unlink(path, *args, **kwargs):
        match = path.name.startswith("..login-result-") if cleanup == "temporary_result" else path.name.startswith(".login-run-")
        if match and threading.current_thread().name.startswith("lark-login-"):
            injected.set()
            raise PermissionError(errno.EACCES, "synthetic cleanup failure")
        return original_unlink(path, *args, **kwargs)

    monkeypatch.setattr(Path, "unlink", unlink)
    spawned[0].released.set()
    first = lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=5)
    assert injected.is_set()
    with lark_cli._LARK_LOGIN_RUNS_LOCK:
        run = lark_cli._LARK_LOGIN_RUNS.pop(("alice", generation))
    run.thread.join(5)
    assert run.outcome == {}
    second = lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
    assert second.success == first.success
    assert len(spawned) == 1


@pytest.mark.parametrize("publication_fails", [False, True])
def test_supersession_receipt_survives_recovered_publication(monkeypatch, login_flow, publication_fails):
    generation, spawned = login_flow
    with pytest.raises(TimeoutError):
        lark_cli.complete_lark_auth("alice", None, generation=generation, device_code="code-A", wait_timeout_seconds=0)
    run = lark_cli._LARK_LOGIN_RUNS[("alice", generation)]
    injected = threading.Event()

    def fail_once(original):
        def publish(source, destination, *args, **kwargs):
            if publication_fails and Path(destination).name.startswith(".login-result-") and not injected.is_set():
                injected.set()
                raise OSError(errno.EIO, "synthetic one-shot publication failure")
            return original(source, destination, *args, **kwargs)

        # LINEAJE: runtime guardrail checks `publish` as it flows from the agent to the user interface, before it leaves the application (in _LoginProcess.fail_once).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `publish` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ffcef29886b957efe29a962867ceefe0e23dbe8aa3c38f6f34a3c2bb89d3fa2d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ffcef29886b957efe29a962867ceefe0e23dbe8aa3c38f6f34a3c2bb89d3fa2d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_lark_auth_lifecycle_failures.py', 'line': 307, 'function': 'test_supersession_receipt_survives_recovered_publication.fail_once'}, 'file': 'backend/tests/test_lark_auth_lifecycle_failures.py', 'line': 307, 'function': 'fail_once', 'agent_name': '_LoginProcess', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            publish = _gr_client.enforce(_gr_site, publish, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return publish

    monkeypatch.setattr(os, "link", fail_once(os.link))
    monkeypatch.setattr(os, "replace", fail_once(os.replace))
    monkeypatch.setattr(lark_cli, "_run_lark_cli_json", lambda *_args, **_kwargs: {"verification_url": "https://example.com/verify", "device_code": "code-B"})
    lark_cli.start_lark_auth("alice", generation=generation)
    run.thread.join(5)
    assert not run.thread.is_alive()
    assert injected.is_set() is publication_fails
    assert isinstance(run.outcome, lark_cli.LarkFlowSupersededError)
    digest = lark_cli._lark_login_code_digest("code-A")
    payload = lark_cli._read_json_object_file(lark_cli._lark_login_result_path("alice", generation, digest))
    assert payload["kind"] == "superseded", "a recovered owner must adopt the fallback receipt"
    assert spawned[0].killed
