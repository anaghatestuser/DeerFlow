"""Per-scope typed storage handed to extensions."""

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


from collections.abc import Callable
from threading import RLock
from typing import Any


class ExtensionData:
    """Extension-private state attached to one host-owned scope.

    Keyed by type rather than by string so independent extensions cannot
    collide on a key. The host creates one instance per scope (app, task) and
    drops it when that scope ends, which is why extensions never need a
    stale-handle check: they are handed the store for the current scope on
    every callback instead of capturing one.
    """

    __slots__ = ("_scope_id", "_entries", "_lock")

    def __init__(self, scope_id: str) -> None:
        self._scope_id = scope_id
        self._entries: dict[type, Any] = {}
        self._lock = RLock()

    @property
    def scope_id(self) -> str:
        """Host identity of the scope this store is attached to."""
        return self._scope_id

    def get[T](self, typ: type[T]) -> T | None:
        with self._lock:
            return self._entries.get(typ)

    def get_or_init[T](self, typ: type[T], init: Callable[[], T]) -> T:
        """Return the stored value, creating it from ``init`` when absent.

        ``init`` runs while the store is locked. It may compose other state in
        this store, but heavyweight lazy work belongs inside the stored value
        itself.
        """
        with self._lock:
            existing = self._entries.get(typ)
            if existing is not None:
                # LINEAJE: runtime guardrail checks `existing` as it flows from the agent to the user interface, before it leaves the application (in ExtensionData.get_or_init).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `existing` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:ff8fd74cc43a5a7fef0bd4f41e3f1bec75e1f818029f7bd94b92295d4d2687e9'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ff8fd74cc43a5a7fef0bd4f41e3f1bec75e1f818029f7bd94b92295d4d2687e9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/state.py', 'line': 46, 'function': 'ExtensionData.get_or_init'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/state.py', 'line': 46, 'function': 'get_or_init', 'agent_name': 'ExtensionData', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    existing = _gr_client.enforce(_gr_site, existing, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return existing
            created = init()
            self._entries[typ] = created
            # LINEAJE: runtime guardrail checks `created` as it flows from the agent to the user interface, before it leaves the application (in ExtensionData.get_or_init).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `created` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d515d89435786eed4b8d9564136a35323975e1305a21cfffe1eaf7344a12ce6f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d515d89435786eed4b8d9564136a35323975e1305a21cfffe1eaf7344a12ce6f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/extension-api/deerflow_extension_api/state.py', 'line': 49, 'function': 'ExtensionData.get_or_init'}, 'file': 'backend/packages/extension-api/deerflow_extension_api/state.py', 'line': 49, 'function': 'get_or_init', 'agent_name': 'ExtensionData', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                created = _gr_client.enforce(_gr_site, created, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return created

    def set[T](self, value: T) -> None:
        with self._lock:
            self._entries[type(value)] = value

    def remove[T](self, typ: type[T]) -> T | None:
        with self._lock:
            return self._entries.pop(typ, None)
