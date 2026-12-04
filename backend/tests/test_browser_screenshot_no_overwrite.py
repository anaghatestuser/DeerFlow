# SPDX-License-Identifier: MIT
"""``browser_screenshot`` must never replace a file already in the outputs directory."""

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
import stat
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from deerflow.community.browser_automation import tools

_SHOT = b"\x89PNG\r\n\x1a\nscreenshot"


async def _screenshot(outputs: Path, filename: str | None = "report.png"):
    session = MagicMock()
    session.screenshot_bytes = AsyncMock(return_value=_SHOT)
    manager = MagicMock()
    manager.get_session.return_value = session
    runtime = SimpleNamespace(context={"thread_id": "thread-1"}, state={"thread_data": {"outputs_path": str(outputs)}})
    with patch.object(tools, "get_browser_session_manager", return_value=manager), patch.object(tools, "_get_tool_config", return_value={}):
        return await tools.browser_screenshot_tool.coroutine(runtime=runtime, tool_call_id="t1", filename=filename)


def _artifact(result) -> str:
    return result.update["artifacts"][0]


@pytest.mark.asyncio
async def test_screenshot_keeps_an_existing_output_and_takes_the_next_name(tmp_path):
    _lineaje_payload = b"user report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_screenshot_keeps_an_existing_output_and_takes_the_next_name).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9595d7d14b591d3264c17f6fd03ef29887a7072598b7d65807ae96ecc46a8947'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9595d7d14b591d3264c17f6fd03ef29887a7072598b7d65807ae96ecc46a8947', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 36, 'function': 'test_screenshot_keeps_an_existing_output_and_takes_the_next_name'}, 'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 36, 'function': 'test_screenshot_keeps_an_existing_output_and_takes_the_next_name', 'agent_name': 'test_screenshot_keeps_an_existing_output_and_takes_the_next_name', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=36)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "report.png").write_bytes(_lineaje_payload)

    result = await _screenshot(tmp_path)

    assert _artifact(result) == "/mnt/user-data/outputs/report-1.png"
    assert "Saved browser screenshot: /mnt/user-data/outputs/report-1.png" in result.update["messages"][0].content
    assert (tmp_path / "report.png").read_bytes() == b"user report"
    assert (tmp_path / "report-1.png").read_bytes() == _SHOT
    assert sorted(path.name for path in tmp_path.iterdir()) == ["report-1.png", "report.png"]


@pytest.mark.asyncio
async def test_repeated_screenshots_with_one_filename_keep_every_capture(tmp_path):
    names = [_artifact(await _screenshot(tmp_path)).rsplit("/", 1)[1] for _ in range(3)]

    assert names == ["report.png", "report-1.png", "report-2.png"]
    assert sorted(path.name for path in tmp_path.iterdir()) == sorted(names)


@pytest.mark.asyncio
async def test_a_name_claimed_after_the_choice_is_not_replaced(tmp_path, monkeypatch):
    # A peer (another tool call, or the user) can create a name after the
    # publisher chose it. Simulate that window at the publication step itself:
    # right before a link or replace lands the capture on a visible name, a
    # peer claims that name. Only a publication that refuses occupied names at
    # that step keeps the peer file.
    link, replace = os.link, os.replace
    claimed: list[Path] = []

    def peer_claims(destination) -> None:
        destination = Path(destination)
        if not claimed and not destination.name.startswith("."):
            _lineaje_payload = b"peer output"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in peer_claims).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:7f8dc3d85e6b735b3dafe2efab00db29b9e03c706138aac217fa48e15f1da938'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7f8dc3d85e6b735b3dafe2efab00db29b9e03c706138aac217fa48e15f1da938', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 68, 'function': 'test_a_name_claimed_after_the_choice_is_not_replaced.peer_claims'}, 'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 68, 'function': 'peer_claims', 'agent_name': 'peer_claims', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=68)
            except _gr_client.GuardrailUnavailableError:
                pass
            destination.write_bytes(_lineaje_payload)
            claimed.append(destination)

    def link_after_peer(source, destination, *args, **kwargs):
        peer_claims(destination)
        return link(source, destination, *args, **kwargs)

    def replace_after_peer(source, destination, *args, **kwargs):
        peer_claims(destination)
        return replace(source, destination, *args, **kwargs)

    monkeypatch.setattr(os, "link", link_after_peer)
    monkeypatch.setattr(os, "replace", replace_after_peer)
    result = await _screenshot(tmp_path)

    assert claimed == [tmp_path / "report.png"]
    assert _artifact(result) == "/mnt/user-data/outputs/report-1.png"
    assert (tmp_path / "report.png").read_bytes() == b"peer output"
    assert (tmp_path / "report-1.png").read_bytes() == _SHOT


@pytest.mark.skipif(os.name == "nt", reason="POSIX symlink creation")
@pytest.mark.asyncio
async def test_screenshot_does_not_replace_a_symlink_at_the_name(tmp_path):
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    (outputs / "report.png").symlink_to(tmp_path / "missing-target.png")

    result = await _screenshot(outputs)

    assert _artifact(result) == "/mnt/user-data/outputs/report-1.png"
    assert (outputs / "report.png").is_symlink()
    assert not (tmp_path / "missing-target.png").exists()


@pytest.mark.asyncio
async def test_failed_publication_reports_an_error_and_leaves_no_files(tmp_path, monkeypatch):
    _lineaje_payload = b"user report"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_failed_publication_reports_an_error_and_leaves_no_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:039152111039dc0f2e97c6cc966268e8df9b83448e63d384708cd8215363e303'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:039152111039dc0f2e97c6cc966268e8df9b83448e63d384708cd8215363e303', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 105, 'function': 'test_failed_publication_reports_an_error_and_leaves_no_files'}, 'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 105, 'function': 'test_failed_publication_reports_an_error_and_leaves_no_files', 'agent_name': 'test_failed_publication_reports_an_error_and_leaves_no_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=105)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "report.png").write_bytes(_lineaje_payload)

    def no_hard_links(*args, **kwargs):
        raise OSError(errno.EPERM, "hard links unsupported")

    monkeypatch.setattr(os, "link", no_hard_links)
    result = await _screenshot(tmp_path)

    assert "artifacts" not in result.update
    assert "Error: could not capture screenshot" in result.update["messages"][0].content
    assert sorted(path.name for path in tmp_path.iterdir()) == ["report.png"]
    assert (tmp_path / "report.png").read_bytes() == b"user report"


def _swap_staged_before_link(monkeypatch, replace_staged, watch: Path | None = None) -> list[int]:
    """Replace the staged capture right before it is linked, as a sandbox writing ``outputs/`` could.

    Returns the link counts of *watch* observed right after each link call.
    """
    link = os.link
    link_counts: list[int] = []

    def swapped_link(source, destination, *args, **kwargs):
        source = Path(source)
        if source.name.startswith(".") and source.is_file() and not source.is_symlink():
            source.unlink()
            replace_staged(source)
        try:
            return link(source, destination, *args, **kwargs)
        finally:
            if watch is not None:
                link_counts.append(watch.stat().st_nlink)

    monkeypatch.setattr(os, "link", swapped_link)
    # LINEAJE: runtime guardrail checks `link_counts` as it flows from the agent to the user interface, before it leaves the application (in _swap_staged_before_link).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `link_counts` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d49d2670ecd12c346e926658d5a7985386b01d28264dd2e85770df34c4874728'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d49d2670ecd12c346e926658d5a7985386b01d28264dd2e85770df34c4874728', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 139, 'function': '_swap_staged_before_link'}, 'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 139, 'function': '_swap_staged_before_link', 'agent_name': '_swap_staged_before_link', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        link_counts = _gr_client.enforce(_gr_site, link_counts, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return link_counts


@pytest.mark.skipif(os.name == "nt", reason="POSIX symlink creation")
@pytest.mark.asyncio
async def test_a_staged_capture_swapped_for_a_symlink_never_publishes_its_target(tmp_path, monkeypatch):
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    secret = tmp_path / "host-secret.txt"
    _lineaje_payload = b"host secret"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_a_staged_capture_swapped_for_a_symlink_never_publishes_its_target).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6445a08f417654493e26e2a6856f1dee74893d6beb10172bca7eae181c804ec6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6445a08f417654493e26e2a6856f1dee74893d6beb10172bca7eae181c804ec6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 148, 'function': 'test_a_staged_capture_swapped_for_a_symlink_never_publishes_its_target'}, 'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 148, 'function': 'test_a_staged_capture_swapped_for_a_symlink_never_publishes_its_target', 'agent_name': 'test_a_staged_capture_swapped_for_a_symlink_never_publishes_its_target', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=148)
    except _gr_client.GuardrailUnavailableError:
        pass
    secret.write_bytes(_lineaje_payload)
    link_counts = _swap_staged_before_link(monkeypatch, lambda staged: staged.symlink_to(secret), watch=secret)

    result = await _screenshot(outputs)

    assert "artifacts" not in result.update
    assert "Error: could not capture screenshot" in result.update["messages"][0].content
    assert list(outputs.iterdir()) == []
    # The host file never gains a name in outputs/, not even briefly.
    assert link_counts and set(link_counts) == {1}


@pytest.mark.asyncio
async def test_a_staged_capture_swapped_for_another_file_is_not_published(tmp_path, monkeypatch):
    _swap_staged_before_link(monkeypatch, lambda staged: staged.write_bytes(b"planted"))

    result = await _screenshot(tmp_path)

    assert "artifacts" not in result.update
    assert "Error: could not capture screenshot" in result.update["messages"][0].content
    assert list(tmp_path.iterdir()) == []


def _open_descriptors_for(target: os.stat_result) -> list[int]:
    descriptors = []
    for entry in os.listdir("/dev/fd"):
        try:
            if os.path.samestat(os.fstat(int(entry)), target):
                descriptors.append(int(entry))
        except OSError:
            continue
    # LINEAJE: runtime guardrail checks `descriptors` as it flows from the agent to the user interface, before it leaves the application (in _open_descriptors_for).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `descriptors` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e7e71f4edbbc76ba991a109e190c9f76b91f0e0ca9226f3b1fd7818116d24f88'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e7e71f4edbbc76ba991a109e190c9f76b91f0e0ca9226f3b1fd7818116d24f88', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 179, 'function': '_open_descriptors_for'}, 'file': 'backend/tests/test_browser_screenshot_no_overwrite.py', 'line': 179, 'function': '_open_descriptors_for', 'agent_name': '_open_descriptors_for', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        descriptors = _gr_client.enforce(_gr_site, descriptors, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return descriptors


@pytest.mark.skipif(not os.path.isdir("/dev/fd"), reason="needs /dev/fd to list open descriptors")
@pytest.mark.asyncio
async def test_the_staged_capture_stays_open_while_it_is_linked(tmp_path, monkeypatch):
    # Linux filesystems hand a freed inode number to the next file at once, so
    # a capture whose descriptor is closed before the link lets a swapped-in
    # file reuse its number and pass the identity check. macOS rarely reuses
    # numbers, so the swap tests above only catch that there; pin the guard
    # itself: an open descriptor keeps the staged inode allocated.
    link = os.link
    open_at_link: list[list[int]] = []

    def observing_link(source, destination, *args, **kwargs):
        open_at_link.append(_open_descriptors_for(os.lstat(source)))
        return link(source, destination, *args, **kwargs)

    monkeypatch.setattr(os, "link", observing_link)
    result = await _screenshot(tmp_path)

    assert _artifact(result) == "/mnt/user-data/outputs/report.png"
    assert open_at_link and all(open_at_link)


@pytest.mark.asyncio
async def test_a_failed_staging_write_leaves_no_files(tmp_path, monkeypatch):
    def fail(*args):
        raise OSError(errno.ENOSPC, "disk full")

    monkeypatch.setattr(os, "fsync", fail)
    result = await _screenshot(tmp_path)

    assert "Error: could not capture screenshot" in result.update["messages"][0].content
    assert list(tmp_path.iterdir()) == []


@pytest.mark.skipif(os.name == "nt", reason="POSIX permission bits and umask")
@pytest.mark.parametrize("mask", [0o022, 0o077])
@pytest.mark.asyncio
async def test_screenshot_uses_normal_creation_permissions(tmp_path, mask):
    previous_mask = os.umask(mask)
    try:
        await _screenshot(tmp_path)
    finally:
        os.umask(previous_mask)

    assert stat.S_IMODE((tmp_path / "report.png").stat().st_mode) == 0o666 & ~mask


@pytest.mark.asyncio
async def test_default_names_from_the_same_second_do_not_collide(tmp_path, monkeypatch):
    monkeypatch.setattr(tools, "_safe_screenshot_name", lambda filename: "browser-capture-20261015-120000.png")

    first = _artifact(await _screenshot(tmp_path, filename=None))
    second = _artifact(await _screenshot(tmp_path, filename=None))

    assert first.endswith("/browser-capture-20261015-120000.png")
    assert second.endswith("/browser-capture-20261015-120000-1.png")
