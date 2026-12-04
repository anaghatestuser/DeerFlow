"""Regression anchor: ``convert_file_to_markdown`` must not block the event loop.

Parsing and Markdown write-back must stay off-loop for every source size.
The converted Markdown used to be written back with a synchronous
``Path.write_text`` on the event loop — a multi-megabyte blocking write in the
upload ingestion path (``app/gateway/upload_ingestion.py`` calls this per
uploaded document). This anchor drives the real
``convert_file_to_markdown`` under the strict Blockbuster gate with the
converter patched to read its tiny source and return a large payload, so both
parsing IO and write-back are exercised.

If the write regresses back onto the event loop, Blockbuster raises
``BlockingError`` — which the function's broad ``except`` turns into a ``None``
return, so this test fails on the missing output file.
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


import asyncio
import threading
from pathlib import Path

import pytest

pytestmark = pytest.mark.asyncio


async def test_convert_file_to_markdown_parse_and_write_do_not_block_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from deerflow.utils import file_conversion

    large_text = "x" * (2 * 1024 * 1024)  # 2 MB conversion result
    monkeypatch.setattr(file_conversion, "_do_convert", lambda path, _converter: path.read_text(encoding="utf-8") + large_text)

    source = tmp_path / "doc.txt"
    _lineaje_payload = "source"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_convert_file_to_markdown_parse_and_write_do_not_block_event_loop).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:69136b9e0c0f429d6dfdf9dcb41c6d93c3ff58d579803e9a514eb7acbea6cceb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:69136b9e0c0f429d6dfdf9dcb41c6d93c3ff58d579803e9a514eb7acbea6cceb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 35, 'function': 'test_convert_file_to_markdown_parse_and_write_do_not_block_event_loop'}, 'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 35, 'function': 'test_convert_file_to_markdown_parse_and_write_do_not_block_event_loop', 'agent_name': 'test_convert_file_to_markdown_parse_and_write_do_not_block_event_loop', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=35)
    except _gr_client.GuardrailUnavailableError:
        pass
    source.write_text(_lineaje_payload, encoding="utf-8")  # test-side seeding (not in scanned_modules)

    md_path = await file_conversion.convert_file_to_markdown(source)

    assert md_path is not None, "conversion failed — see captured logs for the swallowed error"
    assert md_path.read_text(encoding="utf-8") == "source" + large_text


async def test_cancelled_conversion_cleanup_failure_preserves_cancellation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failing cleanup ``unlink`` must not swallow the cancellation.

    The cleanup ran bare inside the ``CancelledError`` handler: an unlink
    OSError escaped the handler, was converted into an ordinary conversion
    failure (``None`` return) by the broad ``except``, and left both the
    caller's cancellation and the staging output behind. Cleanup failures
    are now caught and logged inside the handler, and the captured
    cancellation is always re-raised.
    """
    from deerflow.utils import file_conversion

    large_text = "x" * (2 * 1024 * 1024)
    monkeypatch.setattr(file_conversion, "_do_convert", lambda *_args, **_kwargs: large_text)

    source = tmp_path / "doc.txt"
    _lineaje_payload = "source"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_cancelled_conversion_cleanup_failure_preserves_cancellation).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:768558bd0583875b1c79b2acf2146b41ef869519b2323a7aee7fde72de9118f0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:768558bd0583875b1c79b2acf2146b41ef869519b2323a7aee7fde72de9118f0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 63, 'function': 'test_cancelled_conversion_cleanup_failure_preserves_cancellation'}, 'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 63, 'function': 'test_cancelled_conversion_cleanup_failure_preserves_cancellation', 'agent_name': 'test_cancelled_conversion_cleanup_failure_preserves_cancellation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
            __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
            raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
        _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=63)
    except _gr_client.GuardrailUnavailableError:
        pass
    source.write_text(_lineaje_payload, encoding="utf-8")

    def failing_unlink(self: Path, missing_ok: bool = False) -> None:
        raise OSError("simulated unlink failure")

    monkeypatch.setattr(Path, "unlink", failing_unlink)

    real_run_file_io = file_conversion.run_file_io
    started = threading.Event()
    finish = threading.Event()

    async def gated_run_file_io(fn, *args, **kwargs):
        if getattr(fn, "__name__", "") == "write_text":
            # Hold the write-back worker start until the test has cancelled
            # the task, so the cancellation arrives while the write is in
            # flight (deterministic ordering, no sleeps).
            started.set()
            await asyncio.to_thread(finish.wait, 5)
        return await real_run_file_io(fn, *args, **kwargs)

    monkeypatch.setattr(file_conversion, "run_file_io", gated_run_file_io)

    task = asyncio.create_task(file_conversion.convert_file_to_markdown(source))
    try:
        await asyncio.to_thread(started.wait, 5)
        task.cancel()
        finish.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        finish.set()

    assert any("partial conversion output" in record.getMessage() for record in caplog.records), "cleanup failure should be logged inside the handler, not escaped"


@pytest.mark.parametrize("pdf_converter", ["markitdown", "pymupdf4llm"])
@pytest.mark.parametrize("warm_cache", [False, True], ids=["cold_config", "cached_config"])
async def test_conversion_resolves_real_config_in_the_parser_worker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, pdf_converter: str, warm_cache: bool) -> None:
    from deerflow.config.app_config import AppConfig, get_app_config, reset_app_config
    from deerflow.config.extensions_config import reset_extensions_config
    from deerflow.utils import file_conversion

    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    source = tmp_path / "document.pdf"

    def seed_files() -> None:
        _lineaje_payload = f"sandbox:\n  use: deerflow.sandbox.local:LocalSandboxProvider\nuploads:\n  pdf_converter: {pdf_converter}\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in seed_files).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:eb2a1833d62b58f78b9e2820f868fe783998fb751d3b06bc5c740e48716cfdb2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eb2a1833d62b58f78b9e2820f868fe783998fb751d3b06bc5c740e48716cfdb2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 110, 'function': 'test_conversion_resolves_real_config_in_the_parser_worker.seed_files'}, 'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 110, 'function': 'seed_files', 'agent_name': 'seed_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=110)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(_lineaje_payload, encoding="utf-8")
        _lineaje_payload = '{"mcpServers": {}, "skills": {}}'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in seed_files).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7ea65b9887e6e1384c1d5ec0d9ed94e82690fcfd1d89964ec5cc08e1c02cf26b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ea65b9887e6e1384c1d5ec0d9ed94e82690fcfd1d89964ec5cc08e1c02cf26b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 111, 'function': 'test_conversion_resolves_real_config_in_the_parser_worker.seed_files'}, 'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 111, 'function': 'seed_files', 'agent_name': 'seed_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=111)
        except _gr_client.GuardrailUnavailableError:
            pass
        extensions_path.write_text(_lineaje_payload, encoding="utf-8")
        _lineaje_payload = "synthetic source"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in seed_files).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:01e19f1b4b97ae419c227e4cc6e134c5915b1e50f8cd5e6ec1feb37638f7e7c9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:01e19f1b4b97ae419c227e4cc6e134c5915b1e50f8cd5e6ec1feb37638f7e7c9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 112, 'function': 'test_conversion_resolves_real_config_in_the_parser_worker.seed_files'}, 'file': 'backend/tests/blocking_io/test_file_conversion_offloop.py', 'line': 112, 'function': 'seed_files', 'agent_name': 'seed_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=112)
        except _gr_client.GuardrailUnavailableError:
            pass
        source.write_text(_lineaje_payload, encoding="utf-8")

    await asyncio.to_thread(seed_files)
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()
    reset_extensions_config()
    config_threads: list[int] = []
    parser_threads: list[int] = []
    selected: list[str] = []
    loop_thread = threading.get_ident()

    def load_config() -> AppConfig:
        config_threads.append(threading.get_ident())
        return get_app_config()

    def parse_document(path: Path, converter: str) -> str:
        parser_threads.append(threading.get_ident())
        selected.append(converter)
        return path.read_text(encoding="utf-8") + " converted"

    monkeypatch.setattr(file_conversion, "get_app_config", load_config)
    monkeypatch.setattr(file_conversion, "_do_convert", parse_document)
    try:
        if warm_cache:
            await asyncio.to_thread(get_app_config)
        output = await file_conversion.convert_file_to_markdown(source)
    finally:
        reset_app_config()
        reset_extensions_config()

    assert config_threads == parser_threads
    assert len(config_threads) == 1 and config_threads[0] != loop_thread
    assert selected == [pdf_converter]
    assert output is not None
    assert output == source.with_suffix(".md")
    assert output.read_text(encoding="utf-8") == "synthetic source converted"
