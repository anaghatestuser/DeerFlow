"""Browserless capture names must be claimed atomically, not merely checked.

``_dedupe_output_name`` promises that "an explicit filename never silently
overwrites an earlier capture", but on main name selection (``Path.exists()``)
and publication (``os.replace`` inside ``publish_bytes_atomically``) are two
separate operations. Two ``web_capture`` calls in the same thread outputs
directory can therefore both choose ``report.png`` before either publishes, and
the second publication replaces the first capture while both tools report
success for the same artifact path. ``web_capture_tool`` runs its writer through
``asyncio.to_thread``, so parallel captures are the normal shape rather than a
corner case. Same-second default names collide the same way, because the
generated stem's timestamp has second resolution.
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


import importlib
import logging
import stat
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

import pytest

tools = importlib.import_module("deerflow.community.browserless.tools")
output_names = importlib.import_module("deerflow.utils.output_names")


@pytest.fixture()
def outputs(tmp_path):
    directory = tmp_path / "outputs"
    directory.mkdir()
    # LINEAJE: runtime guardrail checks `directory` as it flows from the agent to the user interface, before it leaves the application (in outputs).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `directory` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6a2bb87479ebcc5350aeb3eb27c805354ddf95bb917e3509ca3ed97d9f5d48bb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6a2bb87479ebcc5350aeb3eb27c805354ddf95bb917e3509ca3ed97d9f5d48bb', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 32, 'function': 'outputs'}, 'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 32, 'function': 'outputs', 'agent_name': 'outputs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        directory = _gr_client.enforce(_gr_site, directory, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return directory


def test_concurrent_captures_do_not_claim_the_same_name(outputs, monkeypatch):
    """Two writers that pick names before either publishes still get distinct files.

    The barrier sits after name selection, which is exactly the interleaving the
    check-then-publish split allows: both writers have committed to a name and
    only then write bytes.
    """
    barrier = threading.Barrier(2, timeout=5)
    real_dedupe = tools._dedupe_output_name

    def choose_then_meet(outputs_path: object, output_name: str) -> str:
        chosen = real_dedupe(outputs_path, output_name)
        barrier.wait()
        # LINEAJE: runtime guardrail checks `chosen` as it flows from the agent to the user interface, before it leaves the application (in choose_then_meet).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `chosen` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:35365dc604a90ef853e82665b9a152eb73b10ac235da7ce89db6806b496334b4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:35365dc604a90ef853e82665b9a152eb73b10ac235da7ce89db6806b496334b4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 48, 'function': 'test_concurrent_captures_do_not_claim_the_same_name.choose_then_meet'}, 'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 48, 'function': 'choose_then_meet', 'agent_name': 'choose_then_meet', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            chosen = _gr_client.enforce(_gr_site, chosen, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return chosen

    monkeypatch.setattr(tools, "_dedupe_output_name", choose_then_meet)
    claimed: dict[str, str] = {}

    def capture(tag: str, content: bytes) -> None:
        claimed[tag] = tools._write_capture_output(outputs, "report.png", content)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(capture, "A", b"first"), pool.submit(capture, "B", b"second")]
        for future in futures:
            future.result()

    assert claimed["A"] != claimed["B"], f"both captures claimed {claimed}"
    assert (outputs / claimed["A"]).read_bytes() == b"first"
    assert (outputs / claimed["B"]).read_bytes() == b"second"


def test_reserved_names_keep_new_file_permissions(outputs):
    """Claiming a name must not change the mode the capture would already have had.

    ``publish_bytes_atomically`` preserves an existing file's mode, so a
    placeholder opened with the wrong default mode would make every capture
    executable rather than ``0o666 & ~umask``.
    """
    reference = outputs / "reference.bin"
    _lineaje_payload = b"x"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_reserved_names_keep_new_file_permissions).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f7537ab2216153839cd4ddb5b8776a969aa97f5e13e5819531f27607a8c0f89a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f7537ab2216153839cd4ddb5b8776a969aa97f5e13e5819531f27607a8c0f89a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 74, 'function': 'test_reserved_names_keep_new_file_permissions'}, 'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 74, 'function': 'test_reserved_names_keep_new_file_permissions', 'agent_name': 'test_reserved_names_keep_new_file_permissions', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=74)
    except _gr_client.GuardrailUnavailableError:
        pass
    reference.write_bytes(_lineaje_payload)
    expected = stat.S_IMODE(reference.stat().st_mode)

    claimed = tools._write_capture_output(outputs, "report.png", b"payload")

    assert stat.S_IMODE((outputs / claimed).stat().st_mode) == expected


def test_reservation_closes_the_descriptor_it_opened(outputs, monkeypatch):
    """The claim is an ``os.open``, so its descriptor has to be released too."""
    real_close = tools.os.close
    closed: list[int] = []

    def spy_close(fd: int) -> None:
        closed.append(fd)
        real_close(fd)

    monkeypatch.setattr(tools.os, "close", spy_close)

    tools._write_capture_output(outputs, "report.png", b"payload")

    assert closed, "the reserved name leaked its file descriptor"


def test_single_writer_still_uses_the_documented_suffix(outputs):
    _lineaje_payload = b"existing"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_single_writer_still_uses_the_documented_suffix).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c4d3b60dcfa6e83894a76336baf5182e856abe92fc674a1a1e589b348684abae'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c4d3b60dcfa6e83894a76336baf5182e856abe92fc674a1a1e589b348684abae', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 99, 'function': 'test_single_writer_still_uses_the_documented_suffix'}, 'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 99, 'function': 'test_single_writer_still_uses_the_documented_suffix', 'agent_name': 'test_single_writer_still_uses_the_documented_suffix', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=99)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs / "report.png").write_bytes(_lineaje_payload)

    assert tools._write_capture_output(outputs, "report.png", b"new") == "report-1.png"
    assert (outputs / "report.png").read_bytes() == b"existing"
    assert (outputs / "report-1.png").read_bytes() == b"new"


def test_publication_failure_does_not_leave_the_reserved_name(outputs, monkeypatch, caplog):
    def failing_publish(path: object, content: bytes) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(tools, "_publish_bytes_atomically", failing_publish)

    with pytest.raises(OSError, match="disk full"):
        tools._write_capture_output(outputs, "report.png", b"payload")

    assert not (outputs / "report.png").exists()
    assert not any(record.name == tools.__name__ and record.levelno >= logging.WARNING for record in caplog.records)


@pytest.mark.parametrize("publication_error", [OSError("disk full"), KeyboardInterrupt("interrupted")], ids=["publication-error", "interruption"])
def test_unlink_failure_warns_without_masking_the_publication_error(outputs, monkeypatch, caplog, publication_error):
    def failing_publish(path: object, content: bytes) -> None:
        raise publication_error

    def failing_unlink(*args: object, **kwargs: object) -> None:
        raise OSError("busy")

    monkeypatch.setattr(tools, "_publish_bytes_atomically", failing_publish)
    monkeypatch.setattr(tools.os, "unlink", failing_unlink)

    with caplog.at_level(logging.WARNING, logger=tools.__name__), pytest.raises(type(publication_error)) as raised:
        tools._write_capture_output(outputs, "report.png", b"payload")
    assert raised.value is publication_error
    destination = outputs / "report.png"
    assert destination.is_file() and destination.stat().st_size == 0
    warnings = [record for record in caplog.records if record.name == tools.__name__ and record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert str(destination) in warnings[0].getMessage()
    assert isinstance(warnings[0].exc_info[1], OSError)
    assert str(warnings[0].exc_info[1]) == "busy"


def test_interruption_propagates_and_frees_the_name(outputs, monkeypatch):
    def interrupting_publish(path: object, content: bytes) -> None:
        raise KeyboardInterrupt

    monkeypatch.setattr(tools, "_publish_bytes_atomically", interrupting_publish)

    with pytest.raises(KeyboardInterrupt):
        tools._write_capture_output(outputs, "report.png", b"payload")

    assert not (outputs / "report.png").exists()


def test_probe_bound_is_inclusive(outputs, monkeypatch):
    """The last probe index is reachable, so a directory full of ``-1``/``-2`` still gets ``-3``."""
    monkeypatch.setattr(output_names, "MAX_COLLISION_PROBES", 3)
    for name in ("report.png", "report-1.png", "report-2.png"):
        _lineaje_payload = b"earlier"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_probe_bound_is_inclusive).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f6dce63499fa983043d8bba694380b61b4e288ea599b7d0b011830f940bcb09b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f6dce63499fa983043d8bba694380b61b4e288ea599b7d0b011830f940bcb09b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 158, 'function': 'test_probe_bound_is_inclusive'}, 'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 158, 'function': 'test_probe_bound_is_inclusive', 'agent_name': 'test_probe_bound_is_inclusive', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=158)
        except _gr_client.GuardrailUnavailableError:
            pass
        (outputs / name).write_bytes(_lineaje_payload)

    assert tools._write_capture_output(outputs, "report.png", b"new") == "report-3.png"


def test_saturated_probe_range_still_reserves_a_fresh_name(outputs, monkeypatch):
    monkeypatch.setattr(output_names, "MAX_COLLISION_PROBES", 2)
    taken = ["report.png", "report-1.png", "report-2.png", "report-3.png"]
    for name in taken:
        _lineaje_payload = b"earlier"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_saturated_probe_range_still_reserves_a_fresh_name).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c836204fe4a6a0ca2f5ea5ce800539467fe1d335fbe612162fa9340e69cea86e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c836204fe4a6a0ca2f5ea5ce800539467fe1d335fbe612162fa9340e69cea86e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 167, 'function': 'test_saturated_probe_range_still_reserves_a_fresh_name'}, 'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 167, 'function': 'test_saturated_probe_range_still_reserves_a_fresh_name', 'agent_name': 'test_saturated_probe_range_still_reserves_a_fresh_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=167)
        except _gr_client.GuardrailUnavailableError:
            pass
        (outputs / name).write_bytes(_lineaje_payload)

    claimed = tools._write_capture_output(outputs, "report.png", b"new")

    assert claimed not in taken
    assert claimed.startswith("report-")
    assert (outputs / claimed).read_bytes() == b"new"
    assert all((outputs / name).read_bytes() == b"earlier" for name in taken)


def test_exhausted_timestamp_claims_refuse_to_overwrite(outputs, monkeypatch):
    """When even the fallback name is held, fail loudly rather than returning it.

    A returned name here would be published onto an existing capture, which is
    the exact silent overwrite the reservation replaces.
    """

    class _FrozenClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 10, 14, 12, 0, 0, 123456, tzinfo=UTC)

    monkeypatch.setattr(output_names, "MAX_COLLISION_PROBES", 1)
    monkeypatch.setattr(output_names, "datetime", _FrozenClock)
    # The timestamped fallbacks offset one frozen clock sample, so they are all
    # distinct names; exhausting them means holding every one of them.
    held = [
        "report.png",
        "report-1.png",
        *(f"report-20261014-120000-{123456 + offset:06d}.png" for offset in range(output_names.MAX_TIMESTAMP_ATTEMPTS)),
    ]
    for name in held:
        _lineaje_payload = b"earlier"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _FrozenClock).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:02f0c26361258463c8dc4b0753ebf2f7ffd72c6bf1b995b9a6df9682bb6e0f12'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:02f0c26361258463c8dc4b0753ebf2f7ffd72c6bf1b995b9a6df9682bb6e0f12', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 199, 'function': 'test_exhausted_timestamp_claims_refuse_to_overwrite'}, 'file': 'backend/tests/test_browserless_capture_name_reservation.py', 'line': 199, 'agent_name': '_FrozenClock', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=199)
        except _gr_client.GuardrailUnavailableError:
            pass
        (outputs / name).write_bytes(_lineaje_payload)

    with pytest.raises(RuntimeError, match="could not reserve an output filename"):
        tools._dedupe_output_name(outputs, "report.png")

    assert all((outputs / name).read_bytes() == b"earlier" for name in held)
