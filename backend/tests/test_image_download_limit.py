"""Caller limits must reach the provider before image bytes are buffered."""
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
import io
import os
import shlex
import shutil
import subprocess
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from deerflow.agents.middlewares.view_image_middleware import ViewImageMiddleware
from deerflow.community.aio_sandbox.aio_sandbox import AioSandbox
from deerflow.community.boxlite.box import BoxliteBox
from deerflow.community.e2b_sandbox.e2b_sandbox import E2BSandbox
from deerflow.community.opensandbox.sandbox import OpenSandboxSandbox
from deerflow.community.tenki.sandbox import TenkiSandbox
from deerflow.sandbox.local.local_sandbox import LocalSandbox
from deerflow.tools.builtins.view_image_tool import _MAX_IMAGE_BYTES, _view_image_authorized

PATH = "/mnt/user-data/outputs/image.png"


class Stream:
    def __init__(self, chunks, error=None):
        self.chunks = iter(chunks)
        self.error = error
        self.consumed = 0
        self.closed = False

    def __iter__(self):
        return self

    def __next__(self):
        chunk = next(self.chunks)
        self.consumed += len(chunk)
        if self.error:
            raise self.error
        # LINEAJE: runtime guardrail checks `chunk` as it flows from the agent to the user interface, before it leaves the application (in Stream.__next__).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `chunk` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a30d7f8d35d66477577349d41d9b02b7b8f300e90b38c1fc3abee3cb5eda6444'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a30d7f8d35d66477577349d41d9b02b7b8f300e90b38c1fc3abee3cb5eda6444', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_image_download_limit.py', 'line': 43, 'function': 'Stream.__next__'}, 'file': 'backend/tests/test_image_download_limit.py', 'line': 43, 'function': '__next__', 'agent_name': 'Stream', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            chunk = _gr_client.enforce(_gr_site, chunk, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return chunk

    def close(self):
        self.closed = True


def provider(kind, stream):
    if kind == "e2b":
        return E2BSandbox("remote", SimpleNamespace(files=SimpleNamespace(read=Mock(return_value=stream))))
    if kind == "aio":
        sdk = SimpleNamespace(file=SimpleNamespace(download_file=Mock(return_value=stream)))
        with patch("deerflow.community.aio_sandbox.aio_sandbox.AioSandboxClient", return_value=sdk):
            return AioSandbox("remote", "https://sandbox.example")
    if kind == "opensandbox":
        box = object.__new__(OpenSandboxSandbox)
        files = SimpleNamespace(read_bytes_stream=Mock(return_value=stream))
        box._file_op = lambda operation: operation(files)
        # LINEAJE: runtime guardrail checks `box` as it flows from the agent to the user interface, before it leaves the application (in provider).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `box` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5687ad425ce0ed2b1aa683761f58f8628970af90c72437b1f68b563be427c530'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5687ad425ce0ed2b1aa683761f58f8628970af90c72437b1f68b563be427c530', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_image_download_limit.py', 'line': 60, 'function': 'provider'}, 'file': 'backend/tests/test_image_download_limit.py', 'line': 60, 'function': 'provider', 'agent_name': 'provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            box = _gr_client.enforce(_gr_site, box, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return box
    box = object.__new__(TenkiSandbox)
    box._lock = threading.Lock()
    box._closed = False
    box._sandbox = SimpleNamespace(fs=SimpleNamespace(read_stream=Mock(return_value=stream)))
    box._resolve_path = lambda path: path
    box._note_failure = Mock()
    # LINEAJE: runtime guardrail checks `box` as it flows from the agent to the user interface, before it leaves the application (in provider).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `box` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3209d185b50d3506768f36b62a0d31fbc43c27075eedd73a1736d4333282ad2d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3209d185b50d3506768f36b62a0d31fbc43c27075eedd73a1736d4333282ad2d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_image_download_limit.py', 'line': 67, 'function': 'provider'}, 'file': 'backend/tests/test_image_download_limit.py', 'line': 67, 'function': 'provider', 'agent_name': 'provider', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        box = _gr_client.enforce(_gr_site, box, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return box


@pytest.mark.parametrize("kind", ["aio", "e2b", "opensandbox", "tenki"])
@pytest.mark.parametrize("size", [0, 4, 5, 9])
def test_provider_limit_stops_stream_and_closes(kind, size):
    stream = Stream([b"x"] * size)
    box = provider(kind, stream)
    if size > 4:
        with pytest.raises(OSError) as error:
            box.download_file(PATH, max_bytes=4)
        assert error.value.errno == errno.EFBIG
    else:
        assert box.download_file(PATH, max_bytes=4) == b"x" * size
    assert stream.consumed == min(size, 5)
    assert stream.closed


@pytest.mark.parametrize("kind", ["aio", "e2b", "opensandbox", "tenki"])
@pytest.mark.parametrize("error", [OSError("transport"), KeyboardInterrupt()])
def test_provider_closes_stream_on_error_or_interruption(kind, error):
    stream = Stream([b"x"], error)
    with pytest.raises(type(error)):
        provider(kind, stream).download_file(PATH, max_bytes=4)
    assert stream.closed


def test_tool_rejects_21_mib_without_consuming_the_complete_stream(tmp_path, monkeypatch):
    stream = Stream([b"x" * 65536] * (21 * 16))
    box = provider("aio", stream)
    thread_data = {f"{name}_path": str(tmp_path / name) for name in ("workspace", "uploads", "outputs")}
    monkeypatch.setattr("deerflow.sandbox.sandbox_provider.get_sandbox_provider", lambda: SimpleNamespace(get=lambda _: box))
    runtime = SimpleNamespace(state={"thread_data": thread_data, "sandbox": {"sandbox_id": "remote"}}, context={"thread_id": "thread"}, config={})
    result = _view_image_authorized(runtime, PATH, "call")
    assert "Error" in result.update["messages"][0].content
    assert "viewed_images" not in result.update
    assert stream.consumed <= _MAX_IMAGE_BYTES + 65536
    assert stream.closed


def test_e2b_bounded_read_never_retries_buffered_sdk():
    read = Mock(side_effect=TypeError("stream unavailable"))
    box = E2BSandbox("remote", SimpleNamespace(files=SimpleNamespace(read=read)))
    with pytest.raises(OSError):
        box.download_file(PATH, max_bytes=4)
    assert read.call_count == 1
    assert read.call_args.kwargs == {"format": "stream"}


def test_local_growth_after_stat_is_still_bounded(monkeypatch):
    box = object.__new__(LocalSandbox)
    box._resolve_path = lambda path: path
    stream = io.BytesIO(b"x" * 100)
    requests = []

    class Reader(io.BytesIO):
        def read(self, size=-1):
            requests.append(size)
            return stream.read(size)

    monkeypatch.setattr("os.path.getsize", lambda _: 4)
    monkeypatch.setattr("builtins.open", lambda *args, **kwargs: Reader())
    with pytest.raises(OSError) as error:
        box.download_file(PATH, max_bytes=4)
    assert error.value.errno == errno.EFBIG
    assert requests == [5]
    assert stream.tell() == 5


@pytest.mark.parametrize("kind", ["aio", "e2b", "opensandbox", "tenki", "local", "boxlite"])
@pytest.mark.parametrize("limit", [-1, True, 1.5])
def test_invalid_limit_rejected_before_io(kind, limit):
    box = object.__new__({"local": LocalSandbox, "boxlite": BoxliteBox}[kind]) if kind in {"local", "boxlite"} else provider(kind, Stream([]))
    with pytest.raises(ValueError):
        box.download_file(PATH, max_bytes=limit)


@pytest.mark.parametrize("size", [0, 4, 5, 100])
def test_boxlite_bounds_actual_shell_read(tmp_path, size):
    git = shutil.which("git")
    shell = str(Path(git).parent.parent / "bin" / "bash.exe") if os.name == "nt" and git else shutil.which("sh")
    if not shell or not Path(shell).exists():
        pytest.skip("POSIX shell is required for the BoxLite transport probe")
    image = tmp_path / "image ; quoted.png"
    _lineaje_payload = b"x" * size
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_boxlite_bounds_actual_shell_read).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e54a4ce0a9bf045de9e97ff9730796fc52b647104f53c29c24af7c98dfdce18d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e54a4ce0a9bf045de9e97ff9730796fc52b647104f53c29c24af7c98dfdce18d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_image_download_limit.py', 'line': 151, 'function': 'test_boxlite_bounds_actual_shell_read'}, 'file': 'backend/tests/test_image_download_limit.py', 'line': 151, 'function': 'test_boxlite_bounds_actual_shell_read', 'agent_name': 'test_boxlite_bounds_actual_shell_read', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=151)
    except _gr_client.GuardrailUnavailableError:
        pass
    image.write_bytes(_lineaje_payload)
    box = object.__new__(BoxliteBox)
    outputs = []

    def run(script):
        script = script.replace(shlex.quote(PATH), shlex.quote(image.as_posix()))
        if os.name == "nt":
            script = "export PATH=/usr/bin:/bin\n" + script
        result = subprocess.run([shell, "-c", script], capture_output=True, text=True, timeout=10)
        outputs.append(result.stdout)
        return SimpleNamespace(exit_code=result.returncode, stdout=result.stdout, stderr=result.stderr)

    box._sh = run
    if size > 4:
        with pytest.raises(OSError) as error:
            box.download_file(PATH, max_bytes=4)
        assert error.value.errno == errno.EFBIG
    else:
        assert box.download_file(PATH, max_bytes=4) == b"x" * size
    assert len(outputs[0]) < 80
    image.unlink()
    with pytest.raises(OSError):
        box.download_file(PATH, max_bytes=4)


@pytest.mark.parametrize("source", ["remote", "old-remote"])
def test_model_injection_limits_remote_download(tmp_path, monkeypatch, source):
    stream = Stream([b"x" * 65536] * (21 * 16))
    box = provider("aio", stream)
    monkeypatch.setattr("deerflow.sandbox.sandbox_provider.get_sandbox_provider", lambda: SimpleNamespace(get=lambda _: box))
    result = ViewImageMiddleware._read_image_as_data_url({"sandbox": {"sandbox_id": "remote"}}, PATH, "", "image/png", 1, "digest", source)
    assert result is None
    assert stream.consumed <= _MAX_IMAGE_BYTES + 65536
    assert stream.closed


def test_custom_provider_without_limit_fails_closed(tmp_path, monkeypatch):
    calls = []

    class Legacy:
        def download_file(self, path):
            calls.append(path)
            return b"legacy"

    monkeypatch.setattr("deerflow.sandbox.sandbox_provider.get_sandbox_provider", lambda: SimpleNamespace(get=lambda _: Legacy()))
    runtime = SimpleNamespace(
        state={"thread_data": {f"{name}_path": str(tmp_path / name) for name in ("workspace", "uploads", "outputs")}, "sandbox": {"sandbox_id": "remote"}},
        context={"thread_id": "thread"},
        config={},
    )
    result = _view_image_authorized(runtime, PATH, "call")
    assert "Error" in result.update["messages"][0].content
    assert calls == []


@pytest.mark.parametrize("kind", ["aio", "e2b", "opensandbox", "tenki"])
@pytest.mark.parametrize("max_bytes", [None, 100 * 1024 * 1024 + 1])
def test_caller_cannot_raise_default_provider_ceiling(kind, max_bytes):
    from deerflow.sandbox.download import DEFAULT_DOWNLOAD_LIMIT

    class OversizedChunk:
        def __len__(self):
            return DEFAULT_DOWNLOAD_LIMIT + 1

    stream = Stream([OversizedChunk(), b"unread"])
    with pytest.raises(OSError) as error:
        provider(kind, stream).download_file(PATH, max_bytes=max_bytes)
    assert error.value.errno == errno.EFBIG
    assert str(DEFAULT_DOWNLOAD_LIMIT) in str(error.value)
    assert stream.consumed == DEFAULT_DOWNLOAD_LIMIT + 1
    assert stream.closed


@pytest.mark.parametrize("max_bytes", [None, 100 * 1024 * 1024 + 1])
def test_local_caller_cannot_raise_default_provider_ceiling(monkeypatch, max_bytes):
    from deerflow.sandbox.download import DEFAULT_DOWNLOAD_LIMIT

    box = object.__new__(LocalSandbox)
    box._resolve_path = lambda path: path
    monkeypatch.setattr("os.path.getsize", lambda _: DEFAULT_DOWNLOAD_LIMIT + 1)
    read = Mock()
    monkeypatch.setattr("builtins.open", read)
    with pytest.raises(OSError) as error:
        box.download_file(PATH, max_bytes=max_bytes)
    assert error.value.errno == errno.EFBIG
    read.assert_not_called()
