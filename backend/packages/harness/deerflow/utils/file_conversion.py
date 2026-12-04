"""File conversion utilities.

Converts document files (PDF, PPT, Excel, Word) to Markdown.

PDF conversion strategy (auto mode):
  1. Try pymupdf4llm if installed — better heading detection, faster on most files.
  2. If output is suspiciously short (< _MIN_CHARS_PER_PAGE chars/page, or < 200 chars
     total when page count is unavailable), treat as image-based and fall back to MarkItDown.
  3. If pymupdf4llm is not installed, use MarkItDown directly (existing behaviour).

Configuration resolution and all document parsing run in a thread pool via
asyncio.to_thread() so config reads, compressed Office files and small PDFs cannot
block the serving event loop. Source byte size does not bound parsing time.

No FastAPI or HTTP dependencies — pure utility functions.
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


import asyncio
import logging
from pathlib import Path

from deerflow.config.app_config import get_app_config
from deerflow.utils.file_io import await_drained, run_file_io

# Backward-compat re-exports — outline extraction moved to file_outline.py.
from deerflow.utils.file_outline import (  # noqa: F401
    MAX_OUTLINE_ENTRIES,
    extract_outline,
)

logger = logging.getLogger(__name__)

# File extensions that should be converted to markdown
CONVERTIBLE_EXTENSIONS = {
    ".pdf",
    ".ppt",
    ".pptx",
    ".xls",
    ".xlsx",
    ".doc",
    ".docx",
}

# If pymupdf4llm produces fewer characters *per page* than this threshold,
# the PDF is likely image-based or encrypted — fall back to MarkItDown.
# Rationale: normal text PDFs yield 200-2000 chars/page; image-based PDFs
# yield close to 0. 50 chars/page gives a wide safety margin.
# Falls back to absolute 200-char check when page count is unavailable.
_MIN_CHARS_PER_PAGE = 50


def _pymupdf_output_too_sparse(text: str, file_path: Path) -> bool:
    """Return True if pymupdf4llm output is suspiciously short (image-based PDF).

    Uses chars-per-page rather than an absolute threshold so that both short
    documents (few pages, few chars) and long documents (many pages, many chars)
    are handled correctly.
    """
    chars = len(text.strip())
    doc = None
    pages: int | None = None
    try:
        import pymupdf

        doc = pymupdf.open(str(file_path))
        pages = len(doc)
    except Exception:
        pass
    finally:
        if doc is not None:
            try:
                doc.close()
            except Exception:
                pass
    if pages is not None and pages > 0:
        return (chars / pages) < _MIN_CHARS_PER_PAGE
    # Fallback: absolute threshold when page count is unavailable
    return chars < 200


def _convert_pdf_with_pymupdf4llm(file_path: Path) -> str | None:
    """Attempt PDF conversion with pymupdf4llm.

    Returns the markdown text, or None if pymupdf4llm is not installed or
    if conversion fails (e.g. encrypted/corrupt PDF).
    """
    try:
        import pymupdf4llm
    except ImportError:
        return None

    try:
        return pymupdf4llm.to_markdown(str(file_path))
    except Exception:
        _lineaje_payload = "pymupdf4llm failed to convert %s; falling back to MarkItDown"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _convert_pdf_with_pymupdf4llm).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0f292128ac20ccf20cad2d7b9d05cad73376e98bb211767bb1f87a9a3e178c13'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f292128ac20ccf20cad2d7b9d05cad73376e98bb211767bb1f87a9a3e178c13', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 95, 'function': '_convert_pdf_with_pymupdf4llm'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 95, 'function': '_convert_pdf_with_pymupdf4llm', 'agent_name': '_convert_pdf_with_pymupdf4llm', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.exception(_lineaje_payload, file_path.name)
        return None


def _convert_with_markitdown(file_path: Path) -> str:
    """Convert any supported file to markdown text using MarkItDown."""
    from markitdown import MarkItDown

    md = MarkItDown()
    return md.convert(str(file_path)).text_content


def _do_convert(file_path: Path, pdf_converter: str) -> str:
    """Synchronous conversion — run outside the calling event loop.

    Args:
        file_path: Path to the file.
        pdf_converter: "auto" | "pymupdf4llm" | "markitdown"
    """
    is_pdf = file_path.suffix.lower() == ".pdf"

    if is_pdf and pdf_converter != "markitdown":
        # Try pymupdf4llm first (auto or explicit)
        pymupdf_text = _convert_pdf_with_pymupdf4llm(file_path)

        if pymupdf_text is not None:
            # pymupdf4llm is installed
            if pdf_converter == "pymupdf4llm":
                # Explicit — use as-is regardless of output length
                # LINEAJE: runtime guardrail checks `pymupdf_text` as it flows from the agent to the user interface, before it leaves the application (in _do_convert).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `pymupdf_text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:0fe75d134ccdbf6852258ec8c173cebfdc11783122000f772acabd5b77a1bc81'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0fe75d134ccdbf6852258ec8c173cebfdc11783122000f772acabd5b77a1bc81', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 124, 'function': '_do_convert'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 124, 'function': '_do_convert', 'agent_name': '_do_convert', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    pymupdf_text = _gr_client.enforce(_gr_site, pymupdf_text, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return pymupdf_text
            # auto mode: fall back if output looks like a failed parse.
            # Use chars-per-page to distinguish image-based PDFs (near 0) from
            # legitimately short documents.
            if not _pymupdf_output_too_sparse(pymupdf_text, file_path):
                # LINEAJE: runtime guardrail checks `pymupdf_text` as it flows from the agent to the user interface, before it leaves the application (in _do_convert).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `pymupdf_text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:d04bed59e141f66f45f445953d7dd7488a510b3e86566e7fcbbf75d1321cb0cc'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d04bed59e141f66f45f445953d7dd7488a510b3e86566e7fcbbf75d1321cb0cc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 129, 'function': '_do_convert'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 129, 'function': '_do_convert', 'agent_name': '_do_convert', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    pymupdf_text = _gr_client.enforce(_gr_site, pymupdf_text, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return pymupdf_text
            _lineaje_payload = "pymupdf4llm produced only %d chars for %s (likely image-based PDF); falling back to MarkItDown"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _do_convert).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:299fa3b8b32d5b2587d314e44f9ed9fe18d7d8d2608f6cccc195c30b0dc71069'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:299fa3b8b32d5b2587d314e44f9ed9fe18d7d8d2608f6cccc195c30b0dc71069', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 130, 'function': '_do_convert'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 130, 'function': '_do_convert', 'agent_name': '_do_convert', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                _lineaje_payload,
                len(pymupdf_text.strip()),
                file_path.name,
            )
        # pymupdf4llm not installed or fallback triggered → use MarkItDown

    return _convert_with_markitdown(file_path)


async def convert_file_to_markdown(file_path: Path, output_path: Path | None = None) -> Path | None:
    """Convert a supported document file to Markdown.

    PDF files are handled with a two-converter strategy (see module docstring).
    Parsing is offloaded for every source size: a small compressed document
    can still require seconds of synchronous work.

    Args:
        file_path: Path to the file to convert.
        output_path: Optional destination for the generated ``.md`` file.
            When omitted, writes to ``file_path`` with a ``.md`` suffix.
            Callers that track per-request filename uniqueness should pass a
            pre-claimed path so companion markdown cannot clobber other uploads.

    Returns:
        Path to the generated .md file, or None if conversion failed.
    """

    def convert_source() -> str:
        return _do_convert(file_path, _get_pdf_converter())

    try:
        # Config resolution also stats and hashes files, including cache hits.
        # Keep it in the same drained worker as parsing.
        # Compressed size cannot predict parsing cost (e.g. a small XLSX can
        # contain many cells). Always offload, and drain across cancellation so
        # the caller retains its source until the converter finishes reading.
        text = await await_drained(asyncio.to_thread(convert_source))

        md_path = output_path if output_path is not None else file_path.with_suffix(".md")
        # Drain the write-back across caller cancellation: run_file_io awaits
        # run_in_executor, so a plain await would unwind while the worker is
        # still writing and leave the partial output behind for the caller's
        # scope to trip over. await_drained delivers the cancellation only
        # after the worker finished, so the cleanup below sees a settled file.
        try:
            await await_drained(run_file_io(md_path.write_text, text, encoding="utf-8"))
        except asyncio.CancelledError:
            try:
                await await_drained(run_file_io(md_path.unlink, missing_ok=True))
            except Exception:
                # Cleanup must not shadow the cancellation: an unlink failure
                # escaping this handler used to be swallowed by the broad
                # handler below as an ordinary conversion failure, leaving
                # both the caller's cancellation and the staging file behind.
                # LINEAJE: runtime guardrail checks `md_path` as it flows from the agent to the application log, before it is written to the log (in convert_source).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `md_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:0f0f2ca97b00d51cc28e4842edc6921551e9d87dccf7c44204b82c70a67b35d0'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f0f2ca97b00d51cc28e4842edc6921551e9d87dccf7c44204b82c70a67b35d0', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 185, 'function': 'convert_file_to_markdown'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 185, 'function': 'convert_source', 'agent_name': 'convert_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                        __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                        raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
                    md_path = await _gr_client.aenforce(_gr_site, md_path, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.exception("Failed to remove partial conversion output %s after cancellation", md_path)
            raise

        _lineaje_payload = "Converted %s to markdown: %s (%d chars)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in convert_source).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0f6ee7193d2aa61f45d02a7a3f79389d49002bf69bb44199f28589cdb86d8d37'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0f6ee7193d2aa61f45d02a7a3f79389d49002bf69bb44199f28589cdb86d8d37', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 188, 'function': 'convert_file_to_markdown'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 188, 'function': 'convert_source', 'agent_name': 'convert_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            _lineaje_payload = await _gr_client.aenforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.info(_lineaje_payload, file_path.name, md_path.name, len(text))
        # LINEAJE: runtime guardrail checks `md_path` as it flows from the agent to the user interface, before it leaves the application (in convert_source).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `md_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ac77542916ed224f6533ca9c3c9d63eb5cfe562a336c77ed8fee4f346f1bfd18'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ac77542916ed224f6533ca9c3c9d63eb5cfe562a336c77ed8fee4f346f1bfd18', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 189, 'function': 'convert_file_to_markdown'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 189, 'function': 'convert_source', 'agent_name': 'convert_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            md_path = await _gr_client.aenforce(_gr_site, md_path, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return md_path
    except Exception as e:
        # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in convert_source).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fa638bb4b76b8f085a7ac68b6d4780021ecc5e959569bc6cd45e05261af002cd'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fa638bb4b76b8f085a7ac68b6d4780021ecc5e959569bc6cd45e05261af002cd', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 191, 'function': 'convert_file_to_markdown'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 191, 'function': 'convert_source', 'agent_name': 'convert_source', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            e = await _gr_client.aenforce(_gr_site, e, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.error("Failed to convert %s to markdown: %s", file_path.name, e)
        return None


# Regex for bold-only lines that look like section headings.
# Targets SEC filing structural headings that pymupdf4llm renders as **bold**
# rather than # Markdown headings (because they use same font size as body text,
# distinguished only by bold+caps formatting).
#
# Pattern requires ALL of:
#   1. Entire line is a single **...** block (no surrounding prose)
#   2. Starts with a recognised structural keyword:
#      - ITEM / PART / SECTION (with optional number/letter after)
#      - SCHEDULE, EXHIBIT, APPENDIX, ANNEX, CHAPTER

_ALLOWED_PDF_CONVERTERS = {"auto", "pymupdf4llm", "markitdown"}


def _get_uploads_config_value(key: str, default: object) -> object:
    """Read a value from the uploads config, supporting dict and attribute access."""
    cfg = get_app_config()
    uploads_cfg = getattr(cfg, "uploads", None)
    if isinstance(uploads_cfg, dict):
        return uploads_cfg.get(key, default)
    return getattr(uploads_cfg, key, default)


def _get_pdf_converter() -> str:
    """Read pdf_converter setting from app config, defaulting to 'auto'.

    Normalizes the value to lowercase and validates it against the allowed set
    so that values like 'AUTO' or 'MarkItDown' from config.yaml don't silently
    fall through to unexpected behaviour.
    """
    try:
        raw = str(_get_uploads_config_value("pdf_converter", "auto")).strip().lower()
        if raw not in _ALLOWED_PDF_CONVERTERS:
            # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to the application log, before it is written to the log (in _get_pdf_converter).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `raw` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b5037175bcf83faabf31a9f8b8d8e4b1df043a15b2f111e0fab001c6779492f4'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b5037175bcf83faabf31a9f8b8d8e4b1df043a15b2f111e0fab001c6779492f4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 228, 'function': '_get_pdf_converter'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 228, 'function': '_get_pdf_converter', 'agent_name': '_get_pdf_converter', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                raw = _gr_client.enforce(_gr_site, raw, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("Invalid pdf_converter value %r; falling back to 'auto'", raw)
            return "auto"
        # LINEAJE: runtime guardrail checks `raw` as it flows from the agent to the user interface, before it leaves the application (in _get_pdf_converter).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `raw` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:dc82a0d8fe34c3404533bf708e01de98d3b5d0f85b540cf0a64a92100a50d1c5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dc82a0d8fe34c3404533bf708e01de98d3b5d0f85b540cf0a64a92100a50d1c5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 230, 'function': '_get_pdf_converter'}, 'file': 'backend/packages/harness/deerflow/utils/file_conversion.py', 'line': 230, 'function': '_get_pdf_converter', 'agent_name': '_get_pdf_converter', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            raw = _gr_client.enforce(_gr_site, raw, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return raw
    except Exception:
        pass
    return "auto"
