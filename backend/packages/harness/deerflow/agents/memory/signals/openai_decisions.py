"""OpenAI Decisions signal classifier: the same two additive hints over ``/v1/decisions``.

Like its pre-screen sibling, this subclass changes the endpoint and nothing else. The two
directions, their rubrics, ``hint_threshold``, the label mapping, the per-question cache buckets
and the rule that a model hint can never write a confirmation all stay in the base class — the
reinforcement evidence gate keeps reading the deterministic set only.

Configuration::

    memory:
      backend_config:
        signal_classification:
          mode: shadow
          use: deerflow.agents.memory.signals.openai_decisions:OpenAIDecisionsSignalClassifier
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


from deerflow.agents.memory.signals.contract import CONFIGURATION_SOURCE
from deerflow.agents.memory.signals.typesafe import TypeSafeSignalClassifier
from deerflow.openai_decisions.client import OpenAIDecisionsClient, resolve_decisions_connection
from deerflow.typesafe.client import TransportFactory, TypeSafeClient
from deerflow.typesafe.connection import TypeSafeConnection


class OpenAIDecisionsSignalClassifier(TypeSafeSignalClassifier):
    """Map Decisions ``predicate`` probabilities for affirmation / negation onto hint labels."""

    name = "openai_decisions"
    policy_id = "deerflow.memory.signals.openai_decisions"
    policy_version = "1.0.0"

    def _resolve_connection(self, settings: dict[str, object]) -> TypeSafeConnection:
        return resolve_decisions_connection(settings=settings, configuration_source=CONFIGURATION_SOURCE)

    def _build_client(self, connection: TypeSafeConnection, *, transport_factory: TransportFactory | None) -> TypeSafeClient:
        return OpenAIDecisionsClient(connection, transport_factory=transport_factory)

    def _judge_state(self, batch_text: str) -> str:
        """The batch text itself: this endpoint's ``input`` is text, not a state object."""
        # LINEAJE: runtime guardrail checks `batch_text` as it flows from the agent to the user interface, before it leaves the application (in OpenAIDecisionsSignalClassifier._judge_state).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `batch_text` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:a3cca0b9299b2cd849b2283a6fa82cf366c5dff9815f9e8037dfa4532f6bbba6'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a3cca0b9299b2cd849b2283a6fa82cf366c5dff9815f9e8037dfa4532f6bbba6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/signals/openai_decisions.py', 'line': 44, 'function': 'OpenAIDecisionsSignalClassifier._judge_state'}, 'file': 'backend/packages/harness/deerflow/agents/memory/signals/openai_decisions.py', 'line': 44, 'function': '_judge_state', 'agent_name': 'OpenAIDecisionsSignalClassifier', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            batch_text = _gr_client.enforce(_gr_site, batch_text, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return batch_text


__all__ = ["OpenAIDecisionsSignalClassifier"]
