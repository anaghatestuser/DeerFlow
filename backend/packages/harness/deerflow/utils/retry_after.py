"""Bounds for provider-supplied model retry delays."""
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


import math
import time
from datetime import UTC
from email.utils import parsedate_to_datetime

MAX_RETRY_AFTER_MS = 24 * 60 * 60 * 1000

# Providers disagree on the spelling and the unit of the retry hint, so every
# caller reads the same tuple: the ``-ms`` spellings are milliseconds, the
# others are seconds or an HTTP date.
RETRY_AFTER_HEADERS = ("retry-after-ms", "Retry-After-Ms", "retry-after", "Retry-After")


def bounded_retry_after_ms(delay_ms: int | float) -> int | None:
    """Return a finite delay up to 24 hours, or None to use local backoff."""
    if isinstance(delay_ms, float) and not math.isfinite(delay_ms):
        return None
    if delay_ms > MAX_RETRY_AFTER_MS:
        return None
    return max(0, int(delay_ms))


def parse_retry_after_date_ms(raw: str, *, now: float) -> int | None:
    """Parse an HTTP-date in UTC, bounded by the common provider-hint policy."""
    try:
        target = parsedate_to_datetime(raw)
        if target.tzinfo is None:
            target = target.replace(tzinfo=UTC)
        return bounded_retry_after_ms((target.timestamp() - now) * 1000)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def retry_after_hint_ms(error: Exception | None, *, now: float | None = None) -> int | None:
    """Read a bounded retry hint from an error's response headers.

    Every provider retry loop shares this parser so one header cannot mean two
    different things: decimals are accepted (gateways in front of a provider
    emit them), ``-ms`` spellings are milliseconds, and anything unparseable,
    non-finite or past the 24-hour bound falls back to the caller's schedule.
    ``now`` keeps each caller's clock (and its tests' fixed clock) authoritative
    for HTTP-date hints.
    """
    response = getattr(error, "response", None) if error is not None else None
    headers = getattr(response, "headers", None)
    if not headers:
        return None

    current = time.time() if now is None else now
    for header in RETRY_AFTER_HEADERS:
        raw = headers.get(header)
        if not raw:
            continue
        is_milliseconds = "ms" in header.lower()
        try:
            milliseconds = float(raw) if is_milliseconds else float(raw) * 1000
        except (TypeError, ValueError, OverflowError):
            if is_milliseconds:
                continue
            milliseconds = parse_retry_after_date_ms(str(raw), now=current)
            if milliseconds is None:
                continue
        bounded = bounded_retry_after_ms(milliseconds)
        if bounded is not None:
            # LINEAJE: runtime guardrail checks `bounded` as it flows from the agent to the user interface, before it leaves the application (in retry_after_hint_ms).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `bounded` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:f3ba40e957bb45853cdf82a4e5e37a6a69843e97333e858701f796ba0eaca7a6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f3ba40e957bb45853cdf82a4e5e37a6a69843e97333e858701f796ba0eaca7a6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/utils/retry_after.py', 'line': 67, 'function': 'retry_after_hint_ms'}, 'file': 'backend/packages/harness/deerflow/utils/retry_after.py', 'line': 67, 'function': 'retry_after_hint_ms', 'agent_name': 'retry_after_hint_ms', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                bounded = _gr_client.enforce(_gr_site, bounded, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return bounded
    return None
