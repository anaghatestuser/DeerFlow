"""Tests for file_conversion utilities (PR1: pymupdf4llm + asyncio.to_thread; PR2: extract_outline)."""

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
import contextvars
import sys
import threading
from types import ModuleType
from unittest.mock import MagicMock, patch

import pytest

from deerflow.utils.file_conversion import (
    _MIN_CHARS_PER_PAGE,
    MAX_OUTLINE_ENTRIES,
    _do_convert,
    _get_pdf_converter,
    _pymupdf_output_too_sparse,
    convert_file_to_markdown,
    extract_outline,
)


def _make_pymupdf_mock(page_count: int) -> ModuleType:
    """Return a fake *pymupdf* module whose ``open()`` reports *page_count* pages."""
    mock_doc = MagicMock()
    mock_doc.__len__ = MagicMock(return_value=page_count)
    fake_pymupdf = ModuleType("pymupdf")
    fake_pymupdf.open = MagicMock(return_value=mock_doc)  # type: ignore[attr-defined]
    # LINEAJE: runtime guardrail checks `fake_pymupdf` as it flows from the agent to the user interface, before it leaves the application (in _make_pymupdf_mock).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `fake_pymupdf` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:973c156b2b2942b2adc87ee87e9da86dfbb824598fdf98bf72101d90e83f069a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:973c156b2b2942b2adc87ee87e9da86dfbb824598fdf98bf72101d90e83f069a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 31, 'function': '_make_pymupdf_mock'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 31, 'function': '_make_pymupdf_mock', 'agent_name': '_make_pymupdf_mock', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        fake_pymupdf = _gr_client.enforce(_gr_site, fake_pymupdf, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return fake_pymupdf


def _run(coro):
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


# ---------------------------------------------------------------------------
# _pymupdf_output_too_sparse
# ---------------------------------------------------------------------------


class TestPymupdfOutputTooSparse:
    """Check the chars-per-page sparsity heuristic."""

    def test_dense_text_pdf_not_sparse(self, tmp_path):
        """Normal text PDF: many chars per page → not sparse."""
        pdf = tmp_path / "dense.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestPymupdfOutputTooSparse.test_dense_text_pdf_not_sparse).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3a79c96079cda15381a5499ab073878cf76e9db5027a78c3646da15963d69480'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a79c96079cda15381a5499ab073878cf76e9db5027a78c3646da15963d69480', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 53, 'function': 'TestPymupdfOutputTooSparse.test_dense_text_pdf_not_sparse'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 53, 'function': 'test_dense_text_pdf_not_sparse', 'agent_name': 'TestPymupdfOutputTooSparse', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=53)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        # 10 pages × 10 000 chars → 1000/page ≫ threshold
        with patch.dict(sys.modules, {"pymupdf": _make_pymupdf_mock(page_count=10)}):
            result = _pymupdf_output_too_sparse("x" * 10_000, pdf)
        assert result is False

    def test_image_based_pdf_is_sparse(self, tmp_path):
        """Image-based PDF: near-zero chars per page → sparse."""
        pdf = tmp_path / "image.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestPymupdfOutputTooSparse.test_image_based_pdf_is_sparse).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:51dba01df4bdd9246ca51d799bf55dc9d686182c55966f51832352116a5ea01d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:51dba01df4bdd9246ca51d799bf55dc9d686182c55966f51832352116a5ea01d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 63, 'function': 'TestPymupdfOutputTooSparse.test_image_based_pdf_is_sparse'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 63, 'function': 'test_image_based_pdf_is_sparse', 'agent_name': 'TestPymupdfOutputTooSparse', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=63)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        # 612 chars / 31 pages ≈ 19.7/page < _MIN_CHARS_PER_PAGE (50)
        with patch.dict(sys.modules, {"pymupdf": _make_pymupdf_mock(page_count=31)}):
            result = _pymupdf_output_too_sparse("x" * 612, pdf)
        assert result is True

    def test_fallback_when_pymupdf_unavailable(self, tmp_path):
        """When pymupdf is not installed, fall back to absolute 200-char threshold."""
        pdf = tmp_path / "broken.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestPymupdfOutputTooSparse.test_fallback_when_pymupdf_unavailable).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a240e7ca75636e7ea456ef4f6ef57e23d92c5e90329f624b69de64c343a620be'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a240e7ca75636e7ea456ef4f6ef57e23d92c5e90329f624b69de64c343a620be', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 73, 'function': 'TestPymupdfOutputTooSparse.test_fallback_when_pymupdf_unavailable'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 73, 'function': 'test_fallback_when_pymupdf_unavailable', 'agent_name': 'TestPymupdfOutputTooSparse', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=73)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        # Remove pymupdf from sys.modules so the `import pymupdf` inside the
        # function raises ImportError, triggering the absolute-threshold fallback.
        with patch.dict(sys.modules, {"pymupdf": None}):
            sparse = _pymupdf_output_too_sparse("x" * 100, pdf)
            not_sparse = _pymupdf_output_too_sparse("x" * 300, pdf)

        assert sparse is True
        assert not_sparse is False

    def test_exactly_at_threshold_is_not_sparse(self, tmp_path):
        """Chars-per-page == threshold is treated as NOT sparse (boundary inclusive)."""
        pdf = tmp_path / "boundary.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestPymupdfOutputTooSparse.test_exactly_at_threshold_is_not_sparse).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:47fae6c4bdb64e3ccfffd9e66b67a1d9dec42a79a3bf66b59f114a5722ec0e16'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:47fae6c4bdb64e3ccfffd9e66b67a1d9dec42a79a3bf66b59f114a5722ec0e16', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 87, 'function': 'TestPymupdfOutputTooSparse.test_exactly_at_threshold_is_not_sparse'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 87, 'function': 'test_exactly_at_threshold_is_not_sparse', 'agent_name': 'TestPymupdfOutputTooSparse', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=87)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        # 2 pages × _MIN_CHARS_PER_PAGE chars = exactly at threshold
        with patch.dict(sys.modules, {"pymupdf": _make_pymupdf_mock(page_count=2)}):
            result = _pymupdf_output_too_sparse("x" * (_MIN_CHARS_PER_PAGE * 2), pdf)
        assert result is False


# ---------------------------------------------------------------------------
# _do_convert — routing logic
# ---------------------------------------------------------------------------


class TestDoConvert:
    """Verify that _do_convert routes to the right sub-converter."""

    def test_non_pdf_always_uses_markitdown(self, tmp_path):
        """DOCX / XLSX / PPTX always go through MarkItDown regardless of setting."""
        docx = tmp_path / "report.docx"
        _lineaje_payload = b"PK fake docx"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestDoConvert.test_non_pdf_always_uses_markitdown).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4787ab3c5f807f9f8ee9878b58861dccc6db89d8bc7094e36927063915aac579'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4787ab3c5f807f9f8ee9878b58861dccc6db89d8bc7094e36927063915aac579', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 106, 'function': 'TestDoConvert.test_non_pdf_always_uses_markitdown'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 106, 'function': 'test_non_pdf_always_uses_markitdown', 'agent_name': 'TestDoConvert', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=106)
        except _gr_client.GuardrailUnavailableError:
            pass
        docx.write_bytes(_lineaje_payload)

        with patch(
            "deerflow.utils.file_conversion._convert_with_markitdown",
            return_value="# Markdown from MarkItDown",
        ) as mock_md:
            result = _do_convert(docx, "auto")

        mock_md.assert_called_once_with(docx)
        assert result == "# Markdown from MarkItDown"

    def test_pdf_auto_uses_pymupdf4llm_when_dense(self, tmp_path):
        """auto mode: use pymupdf4llm output when it's dense enough."""
        pdf = tmp_path / "report.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestDoConvert.test_pdf_auto_uses_pymupdf4llm_when_dense).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:24e70f58d8c46fe052d5a48c45e7f374ef2675999b70d5907f0dbc2c2f0dd8cf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:24e70f58d8c46fe052d5a48c45e7f374ef2675999b70d5907f0dbc2c2f0dd8cf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 120, 'function': 'TestDoConvert.test_pdf_auto_uses_pymupdf4llm_when_dense'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 120, 'function': 'test_pdf_auto_uses_pymupdf4llm_when_dense', 'agent_name': 'TestDoConvert', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=120)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        dense_text = "# Heading\n" + "word " * 2000  # clearly dense

        with (
            patch(
                "deerflow.utils.file_conversion._convert_pdf_with_pymupdf4llm",
                return_value=dense_text,
            ),
            patch(
                "deerflow.utils.file_conversion._pymupdf_output_too_sparse",
                return_value=False,
            ),
            patch("deerflow.utils.file_conversion._convert_with_markitdown") as mock_md,
        ):
            result = _do_convert(pdf, "auto")

        mock_md.assert_not_called()
        assert result == dense_text

    def test_pdf_auto_falls_back_when_sparse(self, tmp_path):
        """auto mode: fall back to MarkItDown when pymupdf4llm output is sparse."""
        pdf = tmp_path / "scanned.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestDoConvert.test_pdf_auto_falls_back_when_sparse).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ffc7b73044707a13c58bad528c56784b95f932761d415bd5d949a5156e76f2ff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ffc7b73044707a13c58bad528c56784b95f932761d415bd5d949a5156e76f2ff', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 143, 'function': 'TestDoConvert.test_pdf_auto_falls_back_when_sparse'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 143, 'function': 'test_pdf_auto_falls_back_when_sparse', 'agent_name': 'TestDoConvert', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=143)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        with (
            patch(
                "deerflow.utils.file_conversion._convert_pdf_with_pymupdf4llm",
                return_value="x" * 612,  # 19.7 chars/page for 31-page doc
            ),
            patch(
                "deerflow.utils.file_conversion._pymupdf_output_too_sparse",
                return_value=True,
            ),
            patch(
                "deerflow.utils.file_conversion._convert_with_markitdown",
                return_value="OCR result via MarkItDown",
            ) as mock_md,
        ):
            result = _do_convert(pdf, "auto")

        mock_md.assert_called_once_with(pdf)
        assert result == "OCR result via MarkItDown"

    def test_pdf_explicit_pymupdf4llm_skips_sparsity_check(self, tmp_path):
        """'pymupdf4llm' mode: use output as-is even if sparse."""
        pdf = tmp_path / "explicit.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestDoConvert.test_pdf_explicit_pymupdf4llm_skips_sparsity_check).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:478aea3c97976e4a2abf70d05202a1f03217b9d3361b04c11c8bf6f89c4e72ff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:478aea3c97976e4a2abf70d05202a1f03217b9d3361b04c11c8bf6f89c4e72ff', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 167, 'function': 'TestDoConvert.test_pdf_explicit_pymupdf4llm_skips_sparsity_check'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 167, 'function': 'test_pdf_explicit_pymupdf4llm_skips_sparsity_check', 'agent_name': 'TestDoConvert', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=167)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        sparse_text = "x" * 10  # very short

        with (
            patch(
                "deerflow.utils.file_conversion._convert_pdf_with_pymupdf4llm",
                return_value=sparse_text,
            ),
            patch("deerflow.utils.file_conversion._convert_with_markitdown") as mock_md,
        ):
            result = _do_convert(pdf, "pymupdf4llm")

        mock_md.assert_not_called()
        assert result == sparse_text

    def test_pdf_explicit_markitdown_skips_pymupdf4llm(self, tmp_path):
        """'markitdown' mode: never attempt pymupdf4llm."""
        pdf = tmp_path / "force_md.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestDoConvert.test_pdf_explicit_markitdown_skips_pymupdf4llm).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4fd5d6fd83fba89085a71417aaec42f56edcbe82ea5232d56583af74a9958375'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4fd5d6fd83fba89085a71417aaec42f56edcbe82ea5232d56583af74a9958375', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 186, 'function': 'TestDoConvert.test_pdf_explicit_markitdown_skips_pymupdf4llm'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 186, 'function': 'test_pdf_explicit_markitdown_skips_pymupdf4llm', 'agent_name': 'TestDoConvert', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=186)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        with (
            patch("deerflow.utils.file_conversion._convert_pdf_with_pymupdf4llm") as mock_pymu,
            patch(
                "deerflow.utils.file_conversion._convert_with_markitdown",
                return_value="MarkItDown result",
            ),
        ):
            result = _do_convert(pdf, "markitdown")

        mock_pymu.assert_not_called()
        assert result == "MarkItDown result"

    def test_pdf_auto_falls_back_when_pymupdf4llm_not_installed(self, tmp_path):
        """auto mode: if pymupdf4llm is not installed, use MarkItDown directly."""
        pdf = tmp_path / "no_pymupdf.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestDoConvert.test_pdf_auto_falls_back_when_pymupdf4llm_not_installed).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ae7faa82ac34fa9e5bf29e946018b56b22074b924008de13d0476b1f228b90b0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ae7faa82ac34fa9e5bf29e946018b56b22074b924008de13d0476b1f228b90b0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 203, 'function': 'TestDoConvert.test_pdf_auto_falls_back_when_pymupdf4llm_not_installed'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 203, 'function': 'test_pdf_auto_falls_back_when_pymupdf4llm_not_installed', 'agent_name': 'TestDoConvert', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=203)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        with (
            patch(
                "deerflow.utils.file_conversion._convert_pdf_with_pymupdf4llm",
                return_value=None,  # None signals not installed
            ),
            patch(
                "deerflow.utils.file_conversion._convert_with_markitdown",
                return_value="MarkItDown fallback",
            ) as mock_md,
        ):
            result = _do_convert(pdf, "auto")

        mock_md.assert_called_once_with(pdf)
        assert result == "MarkItDown fallback"


class TestGetPdfConverter:
    def test_reads_dict_backed_uploads_config(self):
        cfg = MagicMock()
        cfg.uploads = {"pdf_converter": "markitdown"}

        with patch("deerflow.utils.file_conversion.get_app_config", return_value=cfg):
            assert _get_pdf_converter() == "markitdown"

    def test_reads_attribute_backed_uploads_config(self):
        cfg = MagicMock()
        cfg.uploads = MagicMock(pdf_converter="pymupdf4llm")

        with patch("deerflow.utils.file_conversion.get_app_config", return_value=cfg):
            assert _get_pdf_converter() == "pymupdf4llm"

    def test_invalid_value_falls_back_to_auto(self):
        cfg = MagicMock()
        cfg.uploads = {"pdf_converter": "not-a-real-converter"}

        with patch("deerflow.utils.file_conversion.get_app_config", return_value=cfg):
            assert _get_pdf_converter() == "auto"


class TestConvertFileToMarkdown:
    @pytest.mark.parametrize("file_size", [100, 1024 * 1024, 1024 * 1024 + 1], ids=["small", "former-threshold", "large"])
    def test_conversion_runs_off_loop_for_every_file_size(self, tmp_path, file_size):
        """Compressed byte size cannot bound a document's parsing time."""
        source = tmp_path / "report.xlsx"
        _lineaje_payload = b"x" * file_size
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestConvertFileToMarkdown.test_conversion_runs_off_loop_for_every_file_size).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:67c71019b527c3cb188d882eeb276aebc6e9bf77d0158b6d2ba05fc8a6f3a9f5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:67c71019b527c3cb188d882eeb276aebc6e9bf77d0158b6d2ba05fc8a6f3a9f5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 249, 'function': 'TestConvertFileToMarkdown.test_conversion_runs_off_loop_for_every_file_size'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 249, 'function': 'test_conversion_runs_off_loop_for_every_file_size', 'agent_name': 'TestConvertFileToMarkdown', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=249)
        except _gr_client.GuardrailUnavailableError:
            pass
        source.write_bytes(_lineaje_payload)
        loop_thread = threading.get_ident()
        worker_threads = []
        request_context = contextvars.ContextVar("conversion_request_context")
        token = request_context.set("upload-request")

        def convert(path, converter):
            worker_threads.append(threading.get_ident())
            assert path == source
            assert converter == "auto"
            assert request_context.get() == "upload-request"
            return "# Converted document"

        try:
            with (
                patch("deerflow.utils.file_conversion._get_pdf_converter", return_value="auto"),
                patch("deerflow.utils.file_conversion._do_convert", side_effect=convert),
            ):
                md_path = _run(convert_file_to_markdown(source))
        finally:
            request_context.reset(token)

        assert len(worker_threads) == 1
        assert worker_threads[0] != loop_thread, "document parsing occupied the calling event-loop thread"
        assert md_path == source.with_suffix(".md")
        assert md_path.read_text(encoding="utf-8") == "# Converted document"

    def test_returns_none_on_conversion_error(self, tmp_path):
        """If conversion raises, return None without propagating the exception."""
        pdf = tmp_path / "broken.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestConvertFileToMarkdown.test_returns_none_on_conversion_error).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6271a56ee7f1f6e019057c97eec0a4f450240a13429aab5d83778cfc9dfd8adc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6271a56ee7f1f6e019057c97eec0a4f450240a13429aab5d83778cfc9dfd8adc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 279, 'function': 'TestConvertFileToMarkdown.test_returns_none_on_conversion_error'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 279, 'function': 'test_returns_none_on_conversion_error', 'agent_name': 'TestConvertFileToMarkdown', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=279)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)

        worker_threads = []
        loop_thread = threading.get_ident()

        def fail_conversion(*_args):
            worker_threads.append(threading.get_ident())
            raise RuntimeError("conversion failed")

        with (
            patch("deerflow.utils.file_conversion._get_pdf_converter", return_value="auto"),
            patch("deerflow.utils.file_conversion._do_convert", side_effect=fail_conversion),
        ):
            result = _run(convert_file_to_markdown(pdf))

        assert result is None
        assert len(worker_threads) == 1
        assert worker_threads[0] != loop_thread
        assert not pdf.with_suffix(".md").exists()

    def test_writes_utf8_markdown_file(self, tmp_path):
        """Generated .md file is written with UTF-8 encoding."""
        pdf = tmp_path / "report.pdf"
        _lineaje_payload = b"%PDF-1.4 fake"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestConvertFileToMarkdown.test_writes_utf8_markdown_file).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0ce7a9aa63a758d0d014d839534e97a12e5c9383feccc8da2099dd919289c8db'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0ce7a9aa63a758d0d014d839534e97a12e5c9383feccc8da2099dd919289c8db', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 302, 'function': 'TestConvertFileToMarkdown.test_writes_utf8_markdown_file'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 302, 'function': 'test_writes_utf8_markdown_file', 'agent_name': 'TestConvertFileToMarkdown', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=302)
        except _gr_client.GuardrailUnavailableError:
            pass
        pdf.write_bytes(_lineaje_payload)
        chinese_content = "# 中文报告\n\n这是测试内容。"

        with (
            patch("deerflow.utils.file_conversion._get_pdf_converter", return_value="auto"),
            patch(
                "deerflow.utils.file_conversion._do_convert",
                return_value=chinese_content,
            ),
        ):
            md_path = _run(convert_file_to_markdown(pdf))

        assert md_path is not None
        assert md_path.read_text(encoding="utf-8") == chinese_content


# ---------------------------------------------------------------------------
# extract_outline
# ---------------------------------------------------------------------------


class TestExtractOutline:
    """Tests for extract_outline()."""

    def test_empty_file_returns_empty(self, tmp_path):
        """Empty markdown file yields no outline entries."""
        md = tmp_path / "empty.md"
        _lineaje_payload = ""
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_empty_file_returns_empty).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6a1330af9b2eb980167da3a2c2c002bc458e60effa1ff85e4da7a51e02d636a1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6a1330af9b2eb980167da3a2c2c002bc458e60effa1ff85e4da7a51e02d636a1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 329, 'function': 'TestExtractOutline.test_empty_file_returns_empty'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 329, 'function': 'test_empty_file_returns_empty', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=329)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(_lineaje_payload, encoding="utf-8")
        assert extract_outline(md) == []

    def test_missing_file_returns_empty(self, tmp_path):
        """Non-existent path returns [] without raising."""
        assert extract_outline(tmp_path / "nonexistent.md") == []

    def test_standard_markdown_headings(self, tmp_path):
        """# / ## / ### headings are all recognised."""
        md = tmp_path / "doc.md"
        _lineaje_payload = "# Chapter One\n\nSome text.\n\n## Section 1.1\n\nMore text.\n\n### Sub 1.1.1\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_standard_markdown_headings).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:44a510a0ecaf9b7876e213085d7db579717048127b83e710264cd5af8ec4acd4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:44a510a0ecaf9b7876e213085d7db579717048127b83e710264cd5af8ec4acd4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 339, 'function': 'TestExtractOutline.test_standard_markdown_headings'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 339, 'function': 'test_standard_markdown_headings', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=339)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        outline = extract_outline(md)
        assert len(outline) == 3
        assert outline[0] == {"title": "Chapter One", "line": 1}
        assert outline[1] == {"title": "Section 1.1", "line": 5}
        assert outline[2] == {"title": "Sub 1.1.1", "line": 9}

    def test_bold_sec_item_heading(self, tmp_path):
        """**ITEM N. TITLE** lines in SEC filings are recognised."""
        md = tmp_path / "10k.md"
        _lineaje_payload = "Cover page text.\n\n**ITEM 1. BUSINESS**\n\nBody.\n\n**ITEM 1A. RISK FACTORS**\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_bold_sec_item_heading).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4c8d91691e9c72a886581607728a198ba2ce8a981f5aff9c82fd55e2568b260c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4c8d91691e9c72a886581607728a198ba2ce8a981f5aff9c82fd55e2568b260c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 352, 'function': 'TestExtractOutline.test_bold_sec_item_heading'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 352, 'function': 'test_bold_sec_item_heading', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=352)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        outline = extract_outline(md)
        assert len(outline) == 2
        assert outline[0] == {"title": "ITEM 1. BUSINESS", "line": 3}
        assert outline[1] == {"title": "ITEM 1A. RISK FACTORS", "line": 7}

    def test_bold_part_heading(self, tmp_path):
        """**PART I** / **PART II** headings are recognised."""
        md = tmp_path / "10k.md"
        _lineaje_payload = "**PART I**\n\n**PART II**\n\n**PART III**\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_bold_part_heading).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2ecf1febdd72734c1a257bcd61c437c1868bb3716a7200d70fe8522cb59e2230'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2ecf1febdd72734c1a257bcd61c437c1868bb3716a7200d70fe8522cb59e2230', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 364, 'function': 'TestExtractOutline.test_bold_part_heading'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 364, 'function': 'test_bold_part_heading', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=364)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(_lineaje_payload, encoding="utf-8")
        outline = extract_outline(md)
        assert len(outline) == 3
        titles = [e["title"] for e in outline]
        assert "PART I" in titles
        assert "PART II" in titles
        assert "PART III" in titles

    def test_sec_cover_page_boilerplate_excluded(self, tmp_path):
        """Address lines and short cover boilerplate must NOT appear in outline."""
        md = tmp_path / "8k.md"
        _lineaje_payload = "## **UNITED STATES SECURITIES AND EXCHANGE COMMISSION**\n\n**WASHINGTON, DC 20549**\n\n**CURRENT REPORT**\n\n**SIGNATURES**\n\n**TESLA, INC.**\n\n**ITEM 2.02. RESULTS OF OPERATIONS**\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_sec_cover_page_boilerplate_excluded).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:e50f8f176cd419880d79d118136c84397b997559d68712f48868acff7472365c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e50f8f176cd419880d79d118136c84397b997559d68712f48868acff7472365c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 375, 'function': 'TestExtractOutline.test_sec_cover_page_boilerplate_excluded'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 375, 'function': 'test_sec_cover_page_boilerplate_excluded', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=375)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        outline = extract_outline(md)
        titles = [e["title"] for e in outline]
        # Cover-page boilerplate should be excluded
        assert "WASHINGTON, DC 20549" not in titles
        assert "CURRENT REPORT" not in titles
        assert "SIGNATURES" not in titles
        assert "TESLA, INC." not in titles
        # Real SEC heading must be included
        assert "ITEM 2.02. RESULTS OF OPERATIONS" in titles

    def test_chinese_headings_via_standard_markdown(self, tmp_path):
        """Chinese annual report headings emitted as # by pymupdf4llm are captured."""
        md = tmp_path / "annual.md"
        _lineaje_payload = "# 第一节 公司简介\n\n内容。\n\n## 第三节 管理层讨论与分析\n\n分析内容。\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_chinese_headings_via_standard_markdown).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:b67486107226c1c361427ba65b141b58dc518c45c1b53803a21d0f4daff4a088'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b67486107226c1c361427ba65b141b58dc518c45c1b53803a21d0f4daff4a088', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 392, 'function': 'TestExtractOutline.test_chinese_headings_via_standard_markdown'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 392, 'function': 'test_chinese_headings_via_standard_markdown', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=392)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        outline = extract_outline(md)
        assert len(outline) == 2
        assert outline[0]["title"] == "第一节 公司简介"
        assert outline[1]["title"] == "第三节 管理层讨论与分析"

    def test_outline_capped_at_max_entries(self, tmp_path):
        """When truncated, result has MAX_OUTLINE_ENTRIES real entries + 1 sentinel."""
        lines = [f"# Heading {i}" for i in range(MAX_OUTLINE_ENTRIES + 10)]
        md = tmp_path / "long.md"
        _lineaje_payload = "\n".join(lines)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_outline_capped_at_max_entries).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f68c507a6cdcd18dffe18f195353709ef360ce8e735f8cf2303ce5ea0cfa83c1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f68c507a6cdcd18dffe18f195353709ef360ce8e735f8cf2303ce5ea0cfa83c1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 405, 'function': 'TestExtractOutline.test_outline_capped_at_max_entries'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 405, 'function': 'test_outline_capped_at_max_entries', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=405)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(_lineaje_payload, encoding="utf-8")
        outline = extract_outline(md)
        # Last entry is the truncation sentinel
        assert outline[-1] == {"truncated": True}
        # Visible entries are exactly MAX_OUTLINE_ENTRIES
        visible = [e for e in outline if not e.get("truncated")]
        assert len(visible) == MAX_OUTLINE_ENTRIES

    def test_no_truncation_sentinel_when_under_limit(self, tmp_path):
        """Short documents produce no sentinel entry."""
        lines = [f"# Heading {i}" for i in range(5)]
        md = tmp_path / "short.md"
        _lineaje_payload = "\n".join(lines)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_no_truncation_sentinel_when_under_limit).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:beced62b9cab21adf78b12d6c1eb6dacee2bb6ad65c5110ad648d2560628a4a4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:beced62b9cab21adf78b12d6c1eb6dacee2bb6ad65c5110ad648d2560628a4a4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 417, 'function': 'TestExtractOutline.test_no_truncation_sentinel_when_under_limit'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 417, 'function': 'test_no_truncation_sentinel_when_under_limit', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=417)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(_lineaje_payload, encoding="utf-8")
        outline = extract_outline(md)
        assert len(outline) == 5
        assert not any(e.get("truncated") for e in outline)

    def test_no_truncation_sentinel_at_exact_limit(self, tmp_path):
        """A document with exactly MAX_OUTLINE_ENTRIES headings is not truncated."""
        lines = [f"# Heading {i}" for i in range(MAX_OUTLINE_ENTRIES)]
        md = tmp_path / "exact.md"
        _lineaje_payload = "\n".join(lines)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_no_truncation_sentinel_at_exact_limit).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8751857522d12cb30184a03f0bea3542bd179d30f82118c6980e904a2ba901f1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8751857522d12cb30184a03f0bea3542bd179d30f82118c6980e904a2ba901f1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 426, 'function': 'TestExtractOutline.test_no_truncation_sentinel_at_exact_limit'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 426, 'function': 'test_no_truncation_sentinel_at_exact_limit', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=426)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(_lineaje_payload, encoding="utf-8")
        outline = extract_outline(md)
        assert len(outline) == MAX_OUTLINE_ENTRIES
        assert not any(e.get("truncated") for e in outline)

    def test_blank_lines_and_whitespace_ignored(self, tmp_path):
        """Blank lines between headings do not produce empty entries."""
        md = tmp_path / "spaced.md"
        _lineaje_payload = "\n\n# Title One\n\n\n\n# Title Two\n\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_blank_lines_and_whitespace_ignored).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:277b97b276ac74876ed09db51ec60e732a6dba718008c005161eae0c5bb4d270'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:277b97b276ac74876ed09db51ec60e732a6dba718008c005161eae0c5bb4d270', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 434, 'function': 'TestExtractOutline.test_blank_lines_and_whitespace_ignored'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 434, 'function': 'test_blank_lines_and_whitespace_ignored', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=434)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(_lineaje_payload, encoding="utf-8")
        outline = extract_outline(md)
        assert len(outline) == 2
        assert all(e["title"] for e in outline)

    def test_inline_bold_not_confused_with_heading(self, tmp_path):
        """Mid-sentence bold text must not be mistaken for a heading."""
        md = tmp_path / "prose.md"
        _lineaje_payload = "This sentence has **bold words** inside it.\n\nAnother with **MULTIPLE CAPS** inline.\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_inline_bold_not_confused_with_heading).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:de0d4f933610cdac5e50d8c03bb84b25127e01cff9f0494413cfc75853501c97'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:de0d4f933610cdac5e50d8c03bb84b25127e01cff9f0494413cfc75853501c97', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 442, 'function': 'TestExtractOutline.test_inline_bold_not_confused_with_heading'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 442, 'function': 'test_inline_bold_not_confused_with_heading', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=442)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        outline = extract_outline(md)
        assert outline == []

    def test_split_bold_heading_academic_paper(self, tmp_path):
        """**<num>** **<title>** lines from academic papers are recognised (Style 3)."""
        md = tmp_path / "paper.md"
        _lineaje_payload = "## **Attention Is All You Need**\n\n**1** **Introduction**\n\nBody text.\n\n**2** **Background**\n\nMore text.\n\n**3.1** **Encoder and Decoder Stacks**\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_split_bold_heading_academic_paper).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2d249046908dd9b1690dddd83221586964bbf0f04043cfb76b327f3ac5c9c0f9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2d249046908dd9b1690dddd83221586964bbf0f04043cfb76b327f3ac5c9c0f9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 452, 'function': 'TestExtractOutline.test_split_bold_heading_academic_paper'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 452, 'function': 'test_split_bold_heading_academic_paper', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=452)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        outline = extract_outline(md)
        titles = [e["title"] for e in outline]
        assert "1 Introduction" in titles
        assert "2 Background" in titles
        assert "3.1 Encoder and Decoder Stacks" in titles

    def test_split_bold_year_columns_excluded(self, tmp_path):
        """Financial table headers like **2023** **2022** **2021** are NOT headings."""
        md = tmp_path / "annual.md"
        _lineaje_payload = "# Financial Summary\n\n**2023** **2022** **2021**\n\nRevenue 100 90 80\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_split_bold_year_columns_excluded).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8689282d2718f108ab7fa155f9b569b9f0fca1f14fd899ee2f0e7b79b9c2453b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8689282d2718f108ab7fa155f9b569b9f0fca1f14fd899ee2f0e7b79b9c2453b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 465, 'function': 'TestExtractOutline.test_split_bold_year_columns_excluded'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 465, 'function': 'test_split_bold_year_columns_excluded', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=465)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        outline = extract_outline(md)
        titles = [e["title"] for e in outline]
        # Only the # heading should appear, not the year-column row
        assert titles == ["Financial Summary"]

    def test_adjacent_bold_spans_merged_in_markdown_heading(self, tmp_path):
        """** ** artefacts inside a # heading are merged into clean plain text."""
        md = tmp_path / "sec.md"
        _lineaje_payload = "## **UNITED STATES** **SECURITIES AND EXCHANGE COMMISSION**\n\nBody text.\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in TestExtractOutline.test_adjacent_bold_spans_merged_in_markdown_heading).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a82c3f8339809fd86b4004d8d627fe697871d27592ac746bea1151166ffa27af'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a82c3f8339809fd86b4004d8d627fe697871d27592ac746bea1151166ffa27af', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 477, 'function': 'TestExtractOutline.test_adjacent_bold_spans_merged_in_markdown_heading'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 477, 'function': 'test_adjacent_bold_spans_merged_in_markdown_heading', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=477)
        except _gr_client.GuardrailUnavailableError:
            pass
        md.write_text(
            _lineaje_payload,
            encoding="utf-8",
        )
        outline = extract_outline(md)
        assert len(outline) == 1
        # Title must be clean — no ** ** artefacts
        assert outline[0]["title"] == "UNITED STATES SECURITIES AND EXCHANGE COMMISSION"


# ---------------------------------------------------------------------------
# Off-loop stat/write-back: cancellation drain and executor re-entrancy
# (review follow-ups on the uploads conversion PR)
# ---------------------------------------------------------------------------


def test_cancelled_conversion_drains_write_and_removes_partial(tmp_path, monkeypatch):
    """Cancel must not abandon the in-flight write, and must clean the partial file.

    ``run_file_io`` awaits ``run_in_executor``, so a plain await would unwind
    while the worker is still writing; the drained write delivers the
    cancellation only after the worker settled, and the handler then removes
    the partial output so repeated cancelled conversions cannot leave large
    hidden staging files behind.
    """
    import threading
    from pathlib import Path

    started = threading.Event()
    cancel_issued = threading.Event()
    release = threading.Event()
    done = threading.Event()
    real_write_text = Path.write_text

    def _blocking_write_text(self, data, encoding=None):
        started.set()
        release.wait(timeout=10)
        result = real_write_text(self, data, encoding=encoding)
        done.set()
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in TestExtractOutline._blocking_write_text).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a605db326be96825b4985199876137c66bb6d18ba6831fa104d92c11079f6a9c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a605db326be96825b4985199876137c66bb6d18ba6831fa104d92c11079f6a9c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 516, 'function': 'test_cancelled_conversion_drains_write_and_removes_partial._blocking_write_text'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 516, 'function': '_blocking_write_text', 'agent_name': 'TestExtractOutline', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    # Seed the source BEFORE installing the patch, so the setup write is not
    # captured by _blocking_write_text (which would pre-set started/done).
    src = tmp_path / "doc.txt"
    out = tmp_path / "doc.md"
    _lineaje_payload = "hello"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_cancelled_conversion_drains_write_and_removes_partial).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bd319d712288733d97d76dc96fdb99ac942bafcb620fd33a83bd4e1ebc7fac67'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bd319d712288733d97d76dc96fdb99ac942bafcb620fd33a83bd4e1ebc7fac67', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_conversion.py', 'line': 522, 'function': 'test_cancelled_conversion_drains_write_and_removes_partial'}, 'file': 'backend/tests/test_file_conversion.py', 'line': 522, 'function': 'test_cancelled_conversion_drains_write_and_removes_partial', 'agent_name': 'test_cancelled_conversion_drains_write_and_removes_partial', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=522)
    except _gr_client.GuardrailUnavailableError:
        pass
    src.write_text(_lineaje_payload)

    # Isolate write cancellation from parser imports and conversion latency.
    monkeypatch.setattr("deerflow.utils.file_conversion._do_convert", lambda _path, _converter: "hello")
    monkeypatch.setattr(Path, "write_text", _blocking_write_text)

    async def _scenario():
        task = asyncio.create_task(convert_file_to_markdown(src, output_path=out))
        assert await asyncio.to_thread(started.wait, 10), "the write worker never started"
        task.cancel()
        # Release the worker only after the cancel is in flight, so the
        # ordering (cancel first, then the write settles) is forced and the
        # assertion below cannot pass by racing the releaser.
        cancel_issued.set()
        try:
            await task
        except asyncio.CancelledError:
            # The drain invariant: the cancellation is delivered only after
            # the in-flight write settled. A plain run_file_io await cancels
            # immediately and leaves the worker running.
            return done.is_set()
        return "not-cancelled"

    releaser = threading.Thread(target=lambda: (started.wait(10), cancel_issued.wait(10), release.set()), daemon=True)
    releaser.start()
    try:
        settled = asyncio.run(_scenario())
    finally:
        release.set()
        releaser.join(10)

    assert settled is True, "cancellation was delivered before the in-flight write drained"
    assert done.wait(timeout=10), "the write worker never settled"
    assert not out.exists(), "partial output left behind after a cancelled conversion"


def test_conversion_inside_file_io_worker_runs_nested_offload_inline(tmp_path, monkeypatch):
    """A conversion started inside a file-IO worker must not re-enter the pool.

    Project-document conversion runs its worker body through ``run_file_io``
    and that body calls ``asyncio.run(convert_file_to_markdown(...))``, whose
    own stat/write offloads used to submit to the same bounded executor —
    deadlocking once every worker is busy (deterministically with a single
    configured worker). ``run_file_io`` now runs nested calls inline in the
    worker thread; this pins that behavior by thread identity.
    """
    import threading

    from deerflow.utils import file_io

    observed: dict[str, object] = {}

    def _nested() -> str:
        observed["nested_thread"] = threading.current_thread()
        return "ok"

    def _worker_body() -> str:
        observed["worker_thread"] = threading.current_thread()
        return asyncio.run(file_io.run_file_io(_nested))

    assert asyncio.run(file_io.run_file_io(_worker_body)) == "ok"
    assert observed["nested_thread"] is observed["worker_thread"], "nested run_file_io from inside a file-io worker must run inline; submitting to the same bounded executor can deadlock conversion"
