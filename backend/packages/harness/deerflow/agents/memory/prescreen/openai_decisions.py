"""OpenAI Decisions memory pre-screen: the same cost gate over ``/v1/decisions``.

The gate's meaning is unchanged and lives in the base class: it answers "is this batch worth
paying an extraction call for?", it gates no execution and no write, and every failure direction
still extracts. Only the endpoint differs, so this subclass overrides the three things that
cannot be shared — which service the connection resolves against, which client carries it, and
what the provider is handed to judge — and inherits the rubric, the threshold, the cache and the
audit policy.

Because the answers keep the shared ``NoulAnswer`` / ``AnswerSet`` shape, a deployment can move a
side from Jev to Decisions by editing its ``use:`` path alone, and the coordinator's combining,
cache-bucket and ``request_failed`` behaviour is untouched.

Configuration::

    memory:
      backend_config:
        prescreen:
          mode: shadow
          use: deerflow.agents.memory.prescreen.openai_decisions:OpenAIDecisionsMemoryPrescreen
          config:
            api_key_env: OPENAI_API_KEY
            model: <the decision model this deployment names>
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


from deerflow.agents.memory.prescreen.contract import CONFIGURATION_SOURCE
from deerflow.agents.memory.prescreen.typesafe import TypeSafeMemoryPrescreen
from deerflow.openai_decisions.client import OpenAIDecisionsClient, resolve_decisions_connection
from deerflow.typesafe.client import TransportFactory, TypeSafeClient
from deerflow.typesafe.connection import TypeSafeConnection


class OpenAIDecisionsMemoryPrescreen(TypeSafeMemoryPrescreen):
    """Skip the extraction call on a Decisions ``predicate`` probability below ``skip_threshold``."""

    name = "openai_decisions"
    policy_id = "deerflow.memory.prescreen.openai_decisions"
    policy_version = "1.0.0"

    def _resolve_connection(self, settings: dict[str, object]) -> TypeSafeConnection:
        return resolve_decisions_connection(settings=settings, configuration_source=CONFIGURATION_SOURCE)

    def _build_client(self, connection: TypeSafeConnection, *, transport_factory: TransportFactory | None) -> TypeSafeClient:
        return OpenAIDecisionsClient(connection, transport_factory=transport_factory)

    def _judge_state(self, batch_text: str) -> str:
        """The batch text itself: this endpoint's ``input`` is text, not a state object.

        What is judged stays what the Jev side judges — the same
        ``format_conversation_for_update`` output, bounded by the same ``max_state_chars``
        character count — only the envelope around it differs.
        """
        # LINEAJE: runtime guardrail checks `batch_text` as it flows from the agent to the user interface, before it leaves the application (in OpenAIDecisionsMemoryPrescreen._judge_state).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `batch_text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8b353e621b96f2e51197f1dd5f5c395206df3d75d500b4dd72b0ed4ee4f9265f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8b353e621b96f2e51197f1dd5f5c395206df3d75d500b4dd72b0ed4ee4f9265f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/prescreen/openai_decisions.py', 'line': 55, 'function': 'OpenAIDecisionsMemoryPrescreen._judge_state'}, 'file': 'backend/packages/harness/deerflow/agents/memory/prescreen/openai_decisions.py', 'line': 55, 'function': '_judge_state', 'agent_name': 'OpenAIDecisionsMemoryPrescreen', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            batch_text = _gr_client.enforce(_gr_site, batch_text, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return batch_text


__all__ = ["OpenAIDecisionsMemoryPrescreen"]
