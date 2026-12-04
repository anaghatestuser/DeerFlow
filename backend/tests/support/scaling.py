"""Growth-rate check for scans that must stay linear on adversarial input.

A fixed time limit passes on a fast machine and fails on a loaded runner, so
``growth`` compares the same call on a small and a large input instead. Time is
the CPU time of the calling thread, which does not count while other processes
hold the core, and each size is the best of several samples that repeat the
call for a few milliseconds. Over a 16x larger input a linear scan grows about
16x (less when fixed costs dominate the small input) and a quadratic one about
256x.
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


import gc
import time
from collections.abc import Callable

SCALE = 16
# Four times the linear growth and a quarter of the quadratic one.
LINEAR_LIMIT = 64


def _best_time(call: Callable[[], object], *, samples: int, sample_seconds: float = 0.005) -> float:
    repeats = 1
    while True:
        started = time.thread_time()
        for _ in range(repeats):
            call()
        if time.thread_time() - started >= sample_seconds or repeats >= 1 << 12:
            break
        repeats *= 4
    best = float("inf")
    for _ in range(samples):
        gc.collect()
        started = time.thread_time()
        for _ in range(repeats):
            call()
        best = min(best, (time.thread_time() - started) / repeats)
    # LINEAJE: runtime guardrail checks `best` as it flows from the agent to the user interface, before it leaves the application (in _best_time).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `best` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aa28466fed7d14365122e3074cdd0c774231fc4bd2f2dc76184ed7adb9aebf30'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aa28466fed7d14365122e3074cdd0c774231fc4bd2f2dc76184ed7adb9aebf30', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/support/scaling.py', 'line': 39, 'function': '_best_time'}, 'file': 'backend/tests/support/scaling.py', 'line': 39, 'function': '_best_time', 'agent_name': '_best_time', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        best = _gr_client.enforce(_gr_site, best, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return best


def growth(run: Callable[[int], object], size: int) -> float:
    """Return how much more CPU time ``run(size * SCALE)`` takes than ``run(size)``."""
    small = _best_time(lambda: run(size), samples=5)
    large = _best_time(lambda: run(size * SCALE), samples=3)
    return large / small
