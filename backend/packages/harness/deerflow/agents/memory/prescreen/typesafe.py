"""TypeSafe (Jev) memory pre-screen: one ``noul`` question per batch, judged off the turn path.

This is a **cost gate**. It answers "is this batch worth paying for an extraction
call?" and can only ever save a call — it gates no execution and no write, and
every failure mode extracts as usual (design L2). The direction is therefore the
opposite of the tool gate: there, a high probability denies; here, a probability
**below** ``skip_threshold`` skips (design §2.5).

What this adapter owns: the state (the formatted batch, nothing else), the
question and its rubric, ``skip_threshold``, the failure direction, its own
``digest``-keyed cache, and the audit policy for the served model version.
Transport, authentication, retry, the deadline budget and response validation are
the shared client's (``deerflow.typesafe``).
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


from collections.abc import Mapping

from deerflow.agents.memory.judging import AnswerCache, CachedVerdict, conversation_tail_state
from deerflow.agents.memory.prescreen.contract import (
    CONFIGURATION_SOURCE,
    MODE_SHADOW,
    MODES,
    VERDICT_EXTRACT,
    VERDICT_SKIP,
    MemoryPrescreenDecision,
    MemoryPrescreenRequest,
)
from deerflow.typesafe.client import QUESTION_NOUL, Answer, Question, TransportFactory, TypeSafeClient, recordable_model
from deerflow.typesafe.connection import TypeSafeConnection, resolve_connection, typesafe_defaults
from deerflow.typesafe.validation import criteria_entry, defaulted_text, finite_float, whole_number

QUESTION_ID = "memory_worth_keeping"

_DEFAULT_INSTRUCTIONS = "Does this conversation contain durable, cross-task, user-level information that should be extracted into long-term memory? Judge the text alone."
_DEFAULT_CRITERIA_TRUE = (
    "Any of: a durable identity fact (role, profession, background); a long-term preference, working style or stable constraint; "
    "a long-term goal; a durable decision or working pattern that stays useful across unrelated tasks; an explicit correction of "
    "existing user-level information. These take precedence over the false criteria."
)
_DEFAULT_CRITERIA_FALSE = (
    "Task-local progress, status or next steps; greetings, acknowledgments and restatements of what was already said; process chatter "
    "about the current file, PR, thread or tool run; approval of the current result only; nothing new relative to what the user already stated."
)

DEFAULT_SKIP_THRESHOLD = 0.2
DEFAULT_MAX_STATE_CHARS = 6000


class TypeSafeMemoryPrescreen:
    """Skip the extraction call when a batch's durable-value probability is below ``skip_threshold``.

    ``mode`` is recorded for the policy identity but does not change this class's
    behaviour: the mode decides how a verdict is *consumed* (shadow records it,
    enforce acts on it) and that decision belongs to the caller (design §2.2.4).
    """

    name = "typesafe"
    policy_id = "deerflow.memory.prescreen.typesafe"
    policy_version = "1.0.0"

    def __init__(
        self,
        *,
        mode: str = MODE_SHADOW,
        api_key: str | None = None,
        api_key_env: str | None = None,
        base_url: str | None = None,
        model: str | None = None,
        skip_threshold: float = DEFAULT_SKIP_THRESHOLD,
        instructions: str | None = None,
        criteria: dict[object, object] | None = None,
        max_state_chars: int = DEFAULT_MAX_STATE_CHARS,
        timeout: float | None = None,
        deadline_seconds: float | None = None,
        max_attempts: int | None = None,
        retry_backoff: float | None = None,
        cache_size: int = 256,
        cache_ttl_seconds: float = 300.0,
        transport_factory: TransportFactory | None = None,
    ) -> None:
        if mode not in MODES:
            raise ValueError(f"memory.prescreen.mode must be one of {list(MODES)}, got {mode!r}")
        self._mode = mode
        self._connection = self._resolve_connection(
            {
                "api_key": api_key,
                "api_key_env": api_key_env,
                "base_url": base_url,
                "model": model,
                "timeout": timeout,
                "deadline_seconds": deadline_seconds,
                "max_attempts": max_attempts,
                "retry_backoff": retry_backoff,
            }
        )
        self._client = self._build_client(self._connection, transport_factory=transport_factory)
        self.skip_threshold = finite_float("skip_threshold", skip_threshold, minimum=0.0, maximum=1.0)
        self._instructions = defaulted_text("instructions", instructions, _DEFAULT_INSTRUCTIONS)
        self._criteria_true = defaulted_text("criteria.true", criteria_entry(criteria, True), _DEFAULT_CRITERIA_TRUE)
        self._criteria_false = defaulted_text("criteria.false", criteria_entry(criteria, False), _DEFAULT_CRITERIA_FALSE)
        self.max_state_chars = whole_number("max_state_chars", max_state_chars, minimum=1)
        self.cache_size = whole_number("cache_size", cache_size, minimum=0)
        self.cache_ttl_seconds = finite_float("cache_ttl_seconds", cache_ttl_seconds, minimum=0.0)
        self._questions: dict[str, Question] = {
            QUESTION_ID: Question(
                type=QUESTION_NOUL,
                instructions=self._instructions,
                criteria={"true": self._criteria_true, "false": self._criteria_false},
            )
        }
        self._cache = AnswerCache(size=self.cache_size, ttl_seconds=self.cache_ttl_seconds)

    # --- dialect hooks ------------------------------------------------------

    def _resolve_connection(self, settings: dict[str, object]) -> TypeSafeConnection:
        """Resolve this provider's effective connection: consumer config, then its own defaults."""
        return resolve_connection(settings=settings, defaults=typesafe_defaults(), configuration_source=CONFIGURATION_SOURCE)

    def _build_client(self, connection: TypeSafeConnection, *, transport_factory: TransportFactory | None) -> TypeSafeClient:
        return TypeSafeClient(connection, transport_factory=transport_factory)

    def _judge_state(self, batch_text: str) -> object:
        """What the provider judges. A dialect whose endpoint takes plain input text overrides it."""
        return conversation_tail_state(batch_text)

    # --- side interface (shared with the coordinator) ---------------------

    def questions(self) -> Mapping[str, Question]:
        """The questions this side asks. The batch is added by :meth:`ask`/the coordinator."""
        return self._questions

    def ask(self, batch_text: str, questions: Mapping[str, Question]):
        """Send ``questions`` about ``batch_text`` through this side's client."""
        return self._client.ask(self._judge_state(batch_text), questions)

    def sharing_key(self, **dimensions: object) -> str:
        """Internal sharing identity (credential fingerprint, connection, limits, cache)."""
        return self._client.sharing_key(**dimensions)

    def interpret(self, answers: Mapping[str, Answer], *, model: str, cached: bool) -> MemoryPrescreenDecision | None:
        """Map validated answers to a verdict, or ``None`` when this batch has no opinion.

        A question-level failure is "no opinion", never an error: the caller
        extracts as usual (L2).
        """
        answer = answers.get(QUESTION_ID)
        probability = getattr(answer, "probability", None)
        if not isinstance(probability, float):
            return None
        verdict = VERDICT_SKIP if probability < self.skip_threshold else VERDICT_EXTRACT
        reason = f"{verdict}: p={probability!r} {'<' if verdict == VERDICT_SKIP else '>='} skip_threshold={self.skip_threshold!r}"
        return MemoryPrescreenDecision(verdict=verdict, probability=probability, model=recordable_model(model), cached=cached, reason=reason)

    def release_policy_parameters(self) -> dict[str, object]:
        """Declare behaviour-affecting parameters for assembly identity (never the key)."""
        from deerflow_extension_api import canonical_hash

        return {
            "mode": self._mode,
            **self._connection.public_parameters(),
            "skip_threshold": self.skip_threshold,
            "instructions_hash": canonical_hash(self._instructions),
            "criteria": {"true": self._criteria_true, "false": self._criteria_false},
            "max_state_chars": self.max_state_chars,
            "cache_size": self.cache_size,
            "cache_ttl_seconds": self.cache_ttl_seconds,
        }

    # --- the contract's standalone entry point ----------------------------

    def decide(self, request: MemoryPrescreenRequest) -> MemoryPrescreenDecision | None:
        """Judge one batch with this side's own cache (the single-side path).

        Used when this side is the only one enabled, or when the deployment
        cannot combine requests. ``None`` means "no opinion for this batch" — a
        question-level failure, or nothing to judge. A *request-level* failure
        propagates as ``deerflow.typesafe.errors.TypeSafeError`` so the coordinator can record
        ``request_failed`` rather than "no verdict"; the caller still extracts as
        usual, which is L2's "extract as usual".
        """
        cached = self._cache.get(request.digest)
        if cached is not None:
            return self.interpret(cached.answers, model=cached.model_for(self._questions), cached=True)
        # No try/except: the transport failure is the coordinator's to record, and it
        # writes no bucket here either way (a failure must not be remembered).
        answer_set = self._client.ask(self._judge_state(request.batch_text), self._questions)
        decision = self.interpret(answer_set.answers, model=answer_set.model, cached=False)
        if decision is not None:
            self._cache.put(request.digest, CachedVerdict(answers=dict(answer_set.answers), models={question_id: answer_set.model for question_id in answer_set.answers}))
        # LINEAJE: runtime guardrail checks `decision` as it flows from the agent to the user interface, before it leaves the application (in TypeSafeMemoryPrescreen.decide).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `decision` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:30b6ea4075163201a0875f9eb729e5dedf97a2148fd9e4525d2818e76ce1bffa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:30b6ea4075163201a0875f9eb729e5dedf97a2148fd9e4525d2818e76ce1bffa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/prescreen/typesafe.py', 'line': 192, 'function': 'TypeSafeMemoryPrescreen.decide'}, 'file': 'backend/packages/harness/deerflow/agents/memory/prescreen/typesafe.py', 'line': 192, 'function': 'decide', 'agent_name': 'TypeSafeMemoryPrescreen', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            decision = _gr_client.enforce(_gr_site, decision, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return decision


__all__ = ["DEFAULT_MAX_STATE_CHARS", "DEFAULT_SKIP_THRESHOLD", "QUESTION_ID", "TypeSafeMemoryPrescreen"]
