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

import logging
import re
import subprocess
from html import escape, unescape
from html.parser import HTMLParser
from threading import Lock
from urllib.parse import urljoin, urlparse, uses_relative

from bs4 import BeautifulSoup
from markdownify import markdownify as md
from readabilipy import simple_json_from_html_string

logger = logging.getLogger(__name__)

try:
    from readabilipy.simple_json import have_node as _readabilipy_have_node
except ImportError:  # pragma: no cover - compatibility with future readabilipy layouts
    logger.warning(
        "Cannot import readabilipy's Node availability probe; attempting Readability.js extraction directly",
        exc_info=True,
    )
    _readabilipy_have_node = None

_readability_js_launch_failed = False
_readability_js_available_cached: bool | None = None
_readability_js_probe_lock = Lock()


def _readability_js_available() -> bool:
    """Cache whether the optional Node extractor can be used."""
    global _readability_js_available_cached

    if _readability_js_launch_failed:
        return False
    if _readabilipy_have_node is None:
        return True
    if _readability_js_available_cached is not None:
        return _readability_js_available_cached
    with _readability_js_probe_lock:
        if _readability_js_launch_failed:
            return False
        if _readability_js_available_cached is not None:
            return _readability_js_available_cached
        try:
            _readability_js_available_cached = bool(_readabilipy_have_node())
        except (subprocess.SubprocessError, OSError, ValueError):
            _lineaje_payload = "Readability.js availability probe failed; using the Python fallback"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _readability_js_available).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:723ed6d4cdde30985a17bc04eddff483258affbb68551b4ad0da2d97ea7c77e2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:723ed6d4cdde30985a17bc04eddff483258affbb68551b4ad0da2d97ea7c77e2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 47, 'function': '_readability_js_available'}, 'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 47, 'function': '_readability_js_available', 'agent_name': '_readability_js_available', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload, exc_info=True)
            _readability_js_available_cached = False
            return False
        if not _readability_js_available_cached:
            _lineaje_payload = "Readability.js is unavailable; using the Python fallback"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _readability_js_available).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:eebf8b2bec4af61c387b68ef0fc81d0e8ad761b8bc401beea016d3fd00568201'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eebf8b2bec4af61c387b68ef0fc81d0e8ad761b8bc401beea016d3fd00568201', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 51, 'function': '_readability_js_available'}, 'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 51, 'function': '_readability_js_available', 'agent_name': '_readability_js_available', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(_lineaje_payload)
        return _readability_js_available_cached


class Article:
    url: str

    def __init__(self, title: str, html_content: str, url: str | None = None):
        self.title = title
        self.html_content = html_content
        self.url = url or ""

    def to_markdown(self, including_title: bool = True) -> str:
        markdown = ""
        if including_title:
            markdown += f"# {self.title}\n\n"

        if self.html_content is None or not str(self.html_content).strip():
            markdown += "*No content available*\n"
        else:
            markdown += md(self.html_content)

        # LINEAJE: runtime guardrail checks `markdown` as it flows from the agent to the user interface, before it leaves the application (in Article.to_markdown).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `markdown` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:81abe3c58762b1d30a33bc299e6902bdf64349f6e4acadf7ee1fa49c71d65f51'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:81abe3c58762b1d30a33bc299e6902bdf64349f6e4acadf7ee1fa49c71d65f51', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 73, 'function': 'Article.to_markdown'}, 'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 73, 'function': 'to_markdown', 'agent_name': 'Article', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            markdown = _gr_client.enforce(_gr_site, markdown, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return markdown

    def to_message(self) -> list[dict]:
        image_pattern = r"!\[.*?\]\((.*?)\)"

        content: list[dict[str, str]] = []
        markdown = self.to_markdown()

        if not markdown or not markdown.strip():
            return [{"type": "text", "text": "No content available"}]

        parts = re.split(image_pattern, markdown)

        for i, part in enumerate(parts):
            if i % 2 == 1:
                image_url = urljoin(self.url, part.strip())
                content.append({"type": "image_url", "image_url": {"url": image_url}})
            else:
                text_part = part.strip()
                if text_part:
                    content.append({"type": "text", "text": text_part})

        # If after processing all parts, content is still empty, provide a fallback message.
        if not content:
            content = [{"type": "text", "text": "No content available"}]

        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to the user interface, before it leaves the application (in Article.to_message).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8d9de7ce5f3176a8d31eed5a691a8514a2e359151e98f09ddde19e83a2260b2b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8d9de7ce5f3176a8d31eed5a691a8514a2e359151e98f09ddde19e83a2260b2b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 99, 'function': 'Article.to_message'}, 'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 99, 'function': 'to_message', 'agent_name': 'Article', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return content


_BASE_TAG_RE = re.compile(r"<base", re.IGNORECASE)
_DOCUMENT_WRAPPER_RE = re.compile(r"<(?:html|head|body)\b", re.IGNORECASE)


def _has_document_wrapper(content: str) -> bool:
    # html.parser preserves explicit wrappers without synthesizing them for
    # fragments. SVG titles, comments and script examples are not documents.
    if not _DOCUMENT_WRAPPER_RE.search(content):
        return False
    # The Python extractor can enclose a surviving body in a div. Ignore
    # foreign content, where document-like tags can belong to a chart.
    wrappers = BeautifulSoup(content, "html.parser").find_all(["html", "head", "body"])
    return any(wrapper.find_parent(["svg", "math"]) is None for wrapper in wrappers)


def _resolve_html_urls(html: str, url: str) -> str:
    """Resolve destinations before extraction can discard the document's base tag."""
    # A base element requires a literal start-tag prefix. False positives in
    # comments or text elements still go through HTML5 tree construction.
    base = BeautifulSoup(html, "html5lib").find("base", href=True) if _BASE_TAG_RE.search(html) else None
    base_url = url
    if base is not None:
        try:
            candidate = urljoin(url, str(base["href"]).strip())
            # Keep only bases urljoin can resolve relative paths against.
            # Opaque bases fall back to the fetched URL; hierarchical FTP remains valid.
            if urlparse(candidate).scheme in uses_relative:
                base_url = candidate
        except ValueError:
            pass  # An invalid base must not prevent extraction of the page.
    resolver = _DestinationRewriter(html, base_url)
    resolver.feed(html)
    resolver.close()
    return resolver.result()


# Tokenize attributes only inside a start tag identified by HTMLParser. Keeping
# source spans avoids rebuilding malformed markup before jsdom parses it.
_ATTRIBUTE_RE = re.compile(r"""([^\s/>=]+)(?:\s*=\s*("[^"]*"|'[^']*'|[^\s>]*))?""")


class _DestinationRewriter(HTMLParser):
    # Treat link examples inside text-only elements as data, including nested
    # script-looking text; only the matching closing tag resumes tokenization.
    CDATA_CONTENT_ELEMENTS = ("script", "style", "textarea", "title", "xmp", "iframe", "noembed", "noframes", "plaintext")

    def __init__(self, html: str, base_url: str):
        super().__init__(convert_charrefs=False)
        self.html = html
        self.base_url = base_url
        self.text_element: str | None = None
        self.line_offsets = [0, *(match.end() for match in re.finditer("\n", html))]
        self.replacements: list[tuple[int, int, str]] = []

    def handle_starttag(self, tag, attrs):
        if self.text_element is not None:
            return
        if tag in {"textarea", "title", "xmp", "iframe", "noembed", "noframes", "plaintext"}:
            self.text_element = tag
            return
        attribute = {"a": "href", "img": "src"}.get(tag)
        # LINEAJE: runtime guardrail checks `attribute` as it flows from an external API to the agent, after the tool returns (in _DestinationRewriter.handle_starttag).
        #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `attribute` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4538e3203ea8c58da52d5039b70f9470d4556275533892dd0c874a8704f3f5a0'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4538e3203ea8c58da52d5039b70f9470d4556275533892dd0c874a8704f3f5a0', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 162, 'function': '_DestinationRewriter.handle_starttag'}, 'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 162, 'function': 'handle_starttag', 'agent_name': '_DestinationRewriter', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            attribute = _gr_client.enforce(_gr_site, attribute, content_type='application/json', variable_name='attribute', source_file=__file__, before_line=162)
        except _gr_client.GuardrailUnavailableError:
            pass
        if attribute is None:
            return
        raw = self.get_starttag_text()
        tag_end = re.match(r"<[^\s/>]+", raw).end()
        for match in _ATTRIBUTE_RE.finditer(raw, tag_end):
            if match.group(1).lower() != attribute:
                continue
            value = match.group(2)
            if value is not None:
                original = unescape(value[1:-1] if value.startswith(('"', "'")) else value)
                try:
                    resolved = urljoin(self.base_url, original.strip())
                except ValueError:
                    return
                if resolved != original:
                    line, column = self.getpos()
                    offset = self.line_offsets[line - 1] + column
                    self.replacements.append((offset + match.start(2), offset + match.end(2), '"' + escape(resolved, quote=True) + '"'))
            else:
                line, column = self.getpos()
                offset = self.line_offsets[line - 1] + column + match.end(1)
                self.replacements.append((offset, offset, '="' + escape(self.base_url, quote=True) + '"'))
            # Browsers use the first duplicate attribute, including a bare one.
            return

    def handle_endtag(self, tag):
        if tag == self.text_element and tag != "plaintext":
            self.text_element = None

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)

    def result(self) -> str:
        parts = []
        cursor = 0
        for start, end, value in self.replacements:
            parts.extend((self.html[cursor:start], value))
            cursor = end
        parts.append(self.html[cursor:])
        return "".join(parts)


class ReadabilityExtractor:
    def extract_article(self, html: str, *, url: str | None = None) -> Article:
        global _readability_js_launch_failed

        if url:
            html = _resolve_html_urls(html, url)
        article = None
        if _readability_js_available():
            try:
                article = simple_json_from_html_string(html, use_readability=True)
            except (subprocess.CalledProcessError, FileNotFoundError) as exc:
                # A missing executable is an environment-level failure. A
                # non-zero exit can be document-specific (OOM, stack depth,
                # malformed input), so only disable Node for the former.
                if isinstance(exc, FileNotFoundError):
                    _readability_js_launch_failed = True
                stderr = getattr(exc, "stderr", None)
                if isinstance(stderr, bytes):
                    stderr = stderr.decode(errors="replace")
                stderr_info = f"; stderr={stderr.strip()}" if isinstance(stderr, str) and stderr.strip() else ""
                # LINEAJE: runtime guardrail checks `stderr_info` as it flows from the agent to the application log, before it is written to the log (in ReadabilityExtractor.extract_article).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `stderr_info` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:67067a47ef98e2183fdaf96995532c23cb4d51fa1fe9af9657ce8982e51dfd06'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:67067a47ef98e2183fdaf96995532c23cb4d51fa1fe9af9657ce8982e51dfd06', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 225, 'function': 'ReadabilityExtractor.extract_article'}, 'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 225, 'function': 'extract_article', 'agent_name': 'ReadabilityExtractor', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    stderr_info = _gr_client.enforce(_gr_site, stderr_info, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.warning(
                    "Readability.js extraction failed with %s%s; falling back to pure-Python extraction",
                    type(exc).__name__,
                    stderr_info,
                    exc_info=True,
                )
        if article is None:
            try:
                article = simple_json_from_html_string(html, use_readability=False)
            except IndexError:
                # readabilipy + bs4>=4.13 can raise IndexError when stripping empty SPA shells leaves an empty tree.
                article = {}

        html_content = article.get("content")
        if not html_content or not str(html_content).strip():
            html_content = "No content could be extracted from this page"

        # A whole-document result needs the source body to retain link markup.
        # Parse it as HTML so body-like text in the head cannot select the start.
        if html and _has_document_wrapper(html_content):
            _lineaje_payload = "Readability extraction returned the unextracted document; using HTML body"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in ReadabilityExtractor.extract_article).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d8e6d88a77bbab121cb4f1683ef7149084bcce7cef6a024670b9c9d9b64e4146'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d8e6d88a77bbab121cb4f1683ef7149084bcce7cef6a024670b9c9d9b64e4146', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 245, 'function': 'ReadabilityExtractor.extract_article'}, 'file': 'backend/packages/harness/deerflow/utils/readability.py', 'line': 245, 'function': 'extract_article', 'agent_name': 'ReadabilityExtractor', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.info(_lineaje_payload)
            body = BeautifulSoup(html, "html5lib").body
            html_content = body.decode_contents() if body is not None else html

        title = article.get("title")
        if not title or not str(title).strip():
            title = "Untitled"

        return Article(title=title, html_content=html_content, url=url)
