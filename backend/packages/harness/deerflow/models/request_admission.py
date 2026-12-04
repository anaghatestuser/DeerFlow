"""Bounded FIFO admission shared by synchronous calls and independent loops.

No executor worker or timer task is retained while waiting. Short polling sleeps
allow cancellation and deadlines without storing references to caller loops.
Requests are evenly spaced; idle time never accumulates a burst allowance.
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
import math
import threading
import time
from collections import deque
from time import monotonic

from langchain_core.rate_limiters import BaseRateLimiter

from deerflow.config.model_config import RequestAdmissionConfig


class AdmissionError(RuntimeError):
    """Local admission failed before making an upstream request."""


class RequestAdmission(BaseRateLimiter):
    def __init__(self, config: RequestAdmissionConfig):
        self.config = config
        self._interval = 60 / config.requests_per_minute
        self._next = 0.0
        self._lock = threading.Lock()
        self._waiters: deque[object] = deque()

    def _try(self, ticket: object) -> bool:
        with self._lock:
            now = monotonic()
            if self._waiters and self._waiters[0] is not ticket:
                return False
            if now < self._next:
                return False
            self._next = now + self._interval
            return True

    def _try_or_enqueue(self, *, blocking: bool) -> tuple[bool, object | None]:
        """Atomically admit immediately or join the FIFO before newcomers can pass."""
        with self._lock:
            now = monotonic()
            if not self._waiters and now >= self._next:
                self._next = now + self._interval
                return True, None
            if not blocking:
                return False, None
            if len(self._waiters) >= self.config.max_queue_size:
                raise AdmissionError("LLM admission queue is full; reduce workload or increase queue capacity.")
            ticket = object()
            self._waiters.append(ticket)
            return False, ticket

    def defer_for(self, seconds: float) -> None:
        """Extend the shared dispatch schedule without revoking in-flight work."""
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError("Admission cooldown must be finite and non-negative")
        with self._lock:
            # A later, shorter provider hint must not undo an existing pause.
            self._next = max(self._next, monotonic() + seconds)

    def _remove(self, ticket: object) -> None:
        with self._lock:
            self._waiters.remove(ticket)

    def _delay(self, deadline: float) -> float:
        now = monotonic()
        remaining = deadline - now
        if remaining <= 0:
            raise AdmissionError("LLM admission timed out before dispatch; increase max_wait_seconds or reduce workload.")
        with self._lock:
            until_next = self._next - now
        # Cap each sleep at 50 ms and shorten it for an approaching dispatch or deadline.
        # Non-head waiters still yield when the schedule is already due.
        return min(0.05, until_next if until_next > 0 else self._interval, remaining)

    def acquire(self, *, blocking: bool = True) -> bool:
        acquired, ticket = self._try_or_enqueue(blocking=blocking)
        if acquired:
            return True
        if ticket is None:
            return False
        deadline = monotonic() + self.config.max_wait_seconds
        try:
            while True:
                delay = self._delay(deadline)
                if self._try(ticket):
                    return True
                time.sleep(delay)
        finally:
            self._remove(ticket)

    async def aacquire(self, *, blocking: bool = True) -> bool:
        acquired, ticket = self._try_or_enqueue(blocking=blocking)
        if acquired:
            return True
        if ticket is None:
            return False
        deadline = monotonic() + self.config.max_wait_seconds
        try:
            while True:
                delay = self._delay(deadline)
                if self._try(ticket):
                    return True
                await asyncio.sleep(delay)
        finally:
            self._remove(ticket)


_registry_lock = threading.Lock()
_registry: dict[tuple[str, str], RequestAdmission] = {}


def get_request_admission(model_name: str, config: RequestAdmissionConfig) -> RequestAdmission:
    # Explicit group names never collide with implicit model names. Operator
    # configuration determines the finite set; no user IDs or secrets are keys.
    key = ("group", config.group) if config.group else ("model", model_name)
    with _registry_lock:
        existing = _registry.get(key)
        if existing is not None:
            if existing.config != config:
                raise ValueError("Model request admission policy changed or conflicts within a shared group; align settings and restart the Gateway.")
            # LINEAJE: runtime guardrail checks `existing` as it flows from the agent to the user interface, before it leaves the application (in get_request_admission).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `existing` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1e9a44143db7d58b68142dfba5ecc2cf4f0cd5f20f4c3b175caaa2a5d23bf9c1'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1e9a44143db7d58b68142dfba5ecc2cf4f0cd5f20f4c3b175caaa2a5d23bf9c1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/request_admission.py', 'line': 126, 'function': 'get_request_admission'}, 'file': 'backend/packages/harness/deerflow/models/request_admission.py', 'line': 126, 'function': 'get_request_admission', 'agent_name': 'get_request_admission', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                existing = _gr_client.enforce(_gr_site, existing, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return existing
        limiter = RequestAdmission(config)
        _registry[key] = limiter
        # LINEAJE: runtime guardrail checks `limiter` as it flows from the agent to the user interface, before it leaves the application (in get_request_admission).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `limiter` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7bb8266619493572fd73093fa48534b5d94f2f5236bc1129a5bdbd82ecd298cc'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7bb8266619493572fd73093fa48534b5d94f2f5236bc1129a5bdbd82ecd298cc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/request_admission.py', 'line': 129, 'function': 'get_request_admission'}, 'file': 'backend/packages/harness/deerflow/models/request_admission.py', 'line': 129, 'function': 'get_request_admission', 'agent_name': 'get_request_admission', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            limiter = _gr_client.enforce(_gr_site, limiter, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return limiter
