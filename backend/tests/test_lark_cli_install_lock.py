"""Behavior tests for the cross-process install lock in ``lark_cli``.

Windows' blocking lock mode (``msvcrt.LK_LOCK``) gives up after roughly ten
seconds and surfaces contention as ``Permission denied``. A real install
(download + setup of the lark/sandbox CLI) can hold the lock far longer, so
the fallback branch must retry the non-blocking acquisition until the region
frees, mirroring the extensions manager's lock.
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


import errno
import threading
import time
from types import SimpleNamespace

import pytest

from deerflow.integrations import lark_cli


class _ContendedFakeMsvcrt:
    """Fake ``msvcrt`` whose lock region stays busy for the first N attempts.

    Records every ``locking`` call so tests can assert the retry cadence and
    the final unlock, independently of the real Windows semantics.
    """

    LK_UNLCK = 0
    LK_LOCK = 1
    LK_NBLCK = 2

    def __init__(self, fail_times: int, *, error_number: int = errno.EDEADLK) -> None:
        self.fail_times = fail_times
        self.error_number = error_number
        self.attempts: list[int] = []
        self.unlocked = 0

    def locking(self, fd: int, mode: int, nbytes: int) -> None:
        self.attempts.append(mode)
        if mode == self.LK_UNLCK:
            self.unlocked += 1
            return None
        blocking_attempts = len(self.attempts) - self.unlocked
        if blocking_attempts <= self.fail_times:
            raise OSError(self.error_number, "Lock unavailable")
        return None


def test_install_lock_retries_until_contention_clears(tmp_path, monkeypatch) -> None:
    """Contention is retried on the Windows fallback instead of failing fast."""
    fake = _ContendedFakeMsvcrt(fail_times=3)
    monkeypatch.setattr(lark_cli, "fcntl", None)
    monkeypatch.setattr(lark_cli, "msvcrt", fake, raising=False)
    sleeps: list[float] = []
    monkeypatch.setattr(lark_cli, "time", SimpleNamespace(sleep=sleeps.append, monotonic=time.monotonic))

    lock_path = tmp_path / ".lark-cli.install.lock"
    entered = False
    with lark_cli._exclusive_install_lock(lock_path, threading.Lock()):
        entered = True

    assert entered
    assert fake.attempts == [fake.LK_NBLCK] * 4 + [fake.LK_UNLCK]
    assert fake.unlocked == 1
    assert sleeps == [0.2] * 3


def test_install_lock_posix_branch_still_flocks(tmp_path, monkeypatch) -> None:
    """The POSIX branch keeps using ``fcntl.flock`` unchanged."""

    class _FakeFcntl:
        LOCK_EX = 2
        LOCK_UN = 8

        def __init__(self) -> None:
            self.ops: list[int] = []

        def flock(self, fd: int, operation: int) -> None:
            self.ops.append(operation)

    fake_fcntl = _FakeFcntl()
    monkeypatch.setattr(lark_cli, "fcntl", fake_fcntl)

    lock_path = tmp_path / ".sandbox-cli.install.lock"
    entered = False
    with lark_cli._exclusive_install_lock(lock_path, threading.Lock()):
        entered = True

    assert entered
    assert fake_fcntl.ops == [_FakeFcntl.LOCK_EX, _FakeFcntl.LOCK_UN]


@pytest.mark.skipif(lark_cli.fcntl is not None, reason="exercises the real msvcrt fallback branch")
def test_install_lock_waits_for_real_windows_contention(tmp_path) -> None:
    """A real second contender acquires the lock once the holder releases.

    The holder keeps the region past ``LK_LOCK``'s ~10s give-up window: a
    blocking-mode contender dies with ``Permission denied`` there, while a
    retrying contender acquires as soon as the holder lets go.
    """
    import msvcrt

    lock_path = tmp_path / ".lark-cli.install.lock"
    _lineaje_payload = b"\0"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_install_lock_waits_for_real_windows_contention).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f391064f5e153cb9a61d51182523320634cbfb524411835f3ec439907ac82a89'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f391064f5e153cb9a61d51182523320634cbfb524411835f3ec439907ac82a89', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_lark_cli_install_lock.py', 'line': 105, 'function': 'test_install_lock_waits_for_real_windows_contention'}, 'file': 'backend/tests/test_lark_cli_install_lock.py', 'line': 105, 'function': 'test_install_lock_waits_for_real_windows_contention', 'agent_name': 'test_install_lock_waits_for_real_windows_contention', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=105)
    except _gr_client.GuardrailUnavailableError:
        pass
    lock_path.write_bytes(_lineaje_payload)

    holder = lock_path.open("a+b")
    holder.seek(0)
    msvcrt.locking(holder.fileno(), msvcrt.LK_NBLCK, 1)

    acquired = threading.Event()
    release = threading.Event()
    errors: list[BaseException] = []

    def contender() -> None:
        try:
            with lark_cli._exclusive_install_lock(lock_path, threading.Lock()):
                acquired.set()
                release.wait(timeout=30)
        except BaseException as exc:  # surfaced via the assertion below
            errors.append(exc)

    thread = threading.Thread(target=contender, daemon=True)
    thread.start()
    try:
        # Keep the region locked past LK_LOCK's ~10s give-up window before
        # releasing it: a blocking-mode contender dies there, a retrying one
        # acquires as soon as the holder lets go.
        time.sleep(12)
        holder.seek(0)
        msvcrt.locking(holder.fileno(), msvcrt.LK_UNLCK, 1)
        holder.close()
        assert acquired.wait(timeout=5), f"contender failed to acquire the contended lock; errors={errors!r}"
    finally:
        release.set()
        thread.join(timeout=10)

    assert not errors


@pytest.mark.parametrize("error_number", [errno.EBADF, errno.EINVAL, errno.EIO, errno.EPERM])
def test_install_lock_propagates_non_contention_errors(tmp_path, monkeypatch, error_number):
    fake = _ContendedFakeMsvcrt(fail_times=1, error_number=error_number)
    monkeypatch.setattr(lark_cli, "fcntl", None)
    monkeypatch.setattr(lark_cli, "msvcrt", fake, raising=False)

    def unexpected_sleep(_delay):
        raise AssertionError("Permanent lock errors must not be retried")

    monkeypatch.setattr(lark_cli, "time", SimpleNamespace(sleep=unexpected_sleep, monotonic=lambda: 0.0))
    thread_lock = threading.Lock()
    with pytest.raises(OSError) as caught:
        with lark_cli._exclusive_install_lock(tmp_path / ".lock", thread_lock):
            pytest.fail("Must not enter after a failed acquisition")

    assert caught.value.errno == error_number
    assert fake.attempts == [fake.LK_NBLCK]
    assert fake.unlocked == 0
    assert not thread_lock.locked()


def test_install_lock_contention_has_a_deadline(tmp_path, monkeypatch):
    fake = _ContendedFakeMsvcrt(fail_times=100)
    monkeypatch.setattr(lark_cli, "fcntl", None)
    monkeypatch.setattr(lark_cli, "msvcrt", fake, raising=False)
    monkeypatch.setattr(lark_cli, "_INSTALL_LOCK_TIMEOUT_SECONDS", 0.5, raising=False)
    now = 0.0
    sleeps = []

    def sleep(delay):
        nonlocal now
        sleeps.append(delay)
        now += delay
        assert now <= 1, "Lock acquisition must not retry forever"

    monkeypatch.setattr(lark_cli, "time", SimpleNamespace(sleep=sleep, monotonic=lambda: now))
    thread_lock = threading.Lock()
    with pytest.raises(TimeoutError, match="Lark install lock timed out"):
        with lark_cli._exclusive_install_lock(tmp_path / ".lock", thread_lock):
            pytest.fail("Must not enter while the lock is held")

    assert sleeps == pytest.approx([0.2, 0.2, 0.1])
    assert fake.attempts == [fake.LK_NBLCK] * 4
    assert fake.unlocked == 0
    assert not thread_lock.locked()
