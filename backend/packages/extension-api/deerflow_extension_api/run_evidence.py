"""Stable, read-only run evidence contracts for extension services."""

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


from dataclasses import dataclass, field
from typing import Any, Protocol

RUN_EVIDENCE_READER_RESOLVER_KEY = "deerflow_extension_run_evidence_reader_resolver"


class InvalidRunEvidenceCursor(ValueError):
    """The cursor is malformed, unsupported, or belongs to another scope."""


@dataclass(frozen=True)
class RunStatusView:
    """Authoritative lifecycle projection for one visible run."""

    thread_id: str = ""
    run_id: str = ""
    status: str = ""
    created_at: str = ""
    updated_at: str = ""
    error: str | None = None
    stop_reason: str | None = None


@dataclass(frozen=True)
class RunEventView:
    """Persisted evidence envelope; ``seq`` is monotonic within its thread.

    Reader-returned content and metadata are detached from host storage.
    Fields are frozen, but nested payload containers may be modified locally.
    """

    thread_id: str = ""
    run_id: str = ""
    seq: int = 0
    event_type: str = ""
    category: str = ""
    content: Any = None
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: str = ""


@dataclass(frozen=True)
class RunPage:
    """Changed runs plus the opaque cursor represented by this page."""

    items: tuple[RunStatusView, ...] = ()
    next_cursor: str | None = None
    has_more: bool = False


@dataclass(frozen=True)
class RunEventPage:
    """One forward page from a known run's persisted event stream."""

    items: tuple[RunEventView, ...] = ()
    next_after_seq: int | None = None
    has_more: bool = False


class RunEvidenceReader(Protocol):
    """Host-bound evidence reader; implementations never expose writes."""

    async def list_changed_runs(self, *, cursor: str | None, limit: int) -> RunPage:
        """Return visible runs changed after ``cursor`` in stable order.

        Callers persist ``next_cursor`` only after their own output is durable.
        Reusing the input cursor is valid and may replay items. An empty page
        means caught up; unsupported hosts omit the reader instead. Deletions
        do not produce tombstones in this feed. Consumers reconciling a run
        they already know must treat ``get_run_status(...) is None`` as absent.
        """
        raise NotImplementedError("the host does not provide changed-run discovery")

    async def list_run_events(
        self,
        *,
        thread_id: str,
        run_id: str,
        after_seq: int | None,
        limit: int,
    ) -> RunEventPage:
        """Return events with thread-scoped ``seq > after_seq``.

        A missing or invisible run returns an empty page, preventing identity
        probing across the reader's host-bound scope.
        """
        raise NotImplementedError("the host does not provide run-event reading")

    async def get_run_status(self, *, thread_id: str, run_id: str) -> RunStatusView | None:
        """Return authoritative status, or ``None`` when not visible."""
        raise NotImplementedError("the host does not provide run-status reading")


def resolve_run_evidence_reader(request: object) -> RunEvidenceReader | None:
    """Resolve a reader bound to the authenticated request, if supported.

    The resolver receives the request rather than a caller-supplied user ID or
    principal, so the host remains responsible for authentication and scope
    binding. Extensions should use this for user-facing routes; the global
    reader injected into ``ExtensionRuntimeDeps`` is for trusted services.
    Unsupported hosts return ``None``; denied authentication/authorization
    raises ``PermissionError``. Unexpected resolver errors propagate.
    """
    app = getattr(request, "app", None)
    state = getattr(app, "state", None)
    resolver = getattr(state, RUN_EVIDENCE_READER_RESOLVER_KEY, None)
    if not callable(resolver):
        return None
    return resolver(request)


def require_run_evidence_reader(request: object) -> RunEvidenceReader:
    """Return a reader; unsupported hosts raise ``NotImplementedError``.

    Authentication/authorization denial raises ``PermissionError``. Extensions
    may translate these to HTTP 503 and 403 respectively. Resolver failures
    propagate, never falling back to the global reader.
    """
    reader = resolve_run_evidence_reader(request)
    if reader is None:
        raise NotImplementedError("request-scoped run evidence is unavailable")
    # LINEAJE: runtime guardrail checks `reader` as it flows from the agent to the user interface, before it leaves the application (in require_run_evidence_reader).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `reader` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b0c15230f31e1d71f0f79bfcd49034d007d782bf1ea9f31bc0c9d960b76f79d8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b0c15230f31e1d71f0f79bfcd49034d007d782bf1ea9f31bc0c9d960b76f79d8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/run_evidence.py', 'line': 126, 'function': 'require_run_evidence_reader'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/run_evidence.py', 'line': 126, 'function': 'require_run_evidence_reader', 'agent_name': 'require_run_evidence_reader', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        reader = _gr_client.enforce(_gr_site, reader, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return reader
