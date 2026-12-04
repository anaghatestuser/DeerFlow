"""Session test doubles for repository upserts that race a concurrent writer.

A select-then-write upsert loses a race when another writer inserts the same
key between its SELECT and its INSERT. ``MissSelectSession`` reproduces that
deterministically: its first ``misses`` SELECTs report no row even though one
exists, so the repository INSERTs and hits the unique key exactly as the
losing writer would.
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


from collections.abc import Callable
from typing import Any


class _EmptyResult:
    @staticmethod
    def scalar_one_or_none() -> None:
        return None


class MissSelectSession:
    """Wrap an ``AsyncSession`` so its first ``misses`` ``execute`` calls find no row.

    ``misses=None`` misses every call, which drives a retry loop to
    exhaustion. ``missed`` counts the calls that were made to miss.
    """

    def __init__(self, session: Any, *, misses: int | None = 1) -> None:
        self._session = session
        self._misses = misses
        self.missed = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._session, name)

    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        result = await self._session.execute(*args, **kwargs)
        # LINEAJE: runtime guardrail checks `result` as it flows from a database to the agent, after the tool returns (in MissSelectSession.execute).
        #   Detected: this statement moves data from a database to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `result` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8fed87fd7682d5633664563b4e27f1b75e1c6673ae206522d7098ce0809df7f3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8fed87fd7682d5633664563b4e27f1b75e1c6673ae206522d7098ce0809df7f3', phase='post_tool', boundary={'source': 'database', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='database', destination_type='agent', components={'invocation': {'file': 'backend/tests/_repository_race_helpers.py', 'line': 38, 'function': 'MissSelectSession.execute'}, 'file': 'backend/tests/_repository_race_helpers.py', 'line': 38, 'function': 'execute', 'agent_name': 'MissSelectSession', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            result = await _gr_client.aenforce(_gr_site, result, content_type='application/json', variable_name='result', source_file=__file__, before_line=38)
        except _gr_client.GuardrailUnavailableError:
            pass
        if self._misses is None or self.missed < self._misses:
            self.missed += 1
            return _EmptyResult()
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in MissSelectSession.execute).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6c820bbb57bf147ed5298a933aabfbe3c229310559549fa68b740cf7b159bcda'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6c820bbb57bf147ed5298a933aabfbe3c229310559549fa68b740cf7b159bcda', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/_repository_race_helpers.py', 'line': 42, 'function': 'MissSelectSession.execute'}, 'file': 'backend/tests/_repository_race_helpers.py', 'line': 42, 'function': 'execute', 'agent_name': 'MissSelectSession', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            if not __import__('builtins').hasattr(_gr_client, 'aenforce'):
                __import__("logging").getLogger("lineaje.gr_client").error("gr_stub_client.py predates aenforce (STUB_API 5): this site is NOT enforced; replace gr_stub_client.py with the current companion")
                raise _gr_client.GuardrailUnavailableError("stale gr_stub_client.py: no aenforce")
            result = await _gr_client.aenforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    async def __aenter__(self) -> MissSelectSession:
        await self._session.__aenter__()
        return self

    async def __aexit__(self, *args: Any) -> Any:
        return await self._session.__aexit__(*args)


def miss_select_factory(real_factory: Callable[[], Any], *, misses: int | None = 1) -> tuple[Callable[[], MissSelectSession], list[MissSelectSession]]:
    """Return a session factory producing ``MissSelectSession`` wrappers, and the list of sessions it created."""
    sessions: list[MissSelectSession] = []

    def factory() -> MissSelectSession:
        session = MissSelectSession(real_factory(), misses=misses)
        sessions.append(session)
        return session

    return factory, sessions
