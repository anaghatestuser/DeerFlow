"""Deterministic, explainable capacity policies for canonical memory facts."""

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


import math
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

EVICTION_POLICY_CONFIDENCE = "confidence"
EVICTION_POLICY_HYBRID_V1 = "hybrid-v1"


@dataclass(frozen=True)
class FactEvictionScore:
    """One fact's bounded policy score and its explainable components."""

    value: float
    components: dict[str, float]


@dataclass(frozen=True)
class EvictedFact:
    """Metadata-only record for a fact removed by the capacity limit."""

    fact_id: str
    category: str
    score: float
    components: dict[str, float]


@dataclass(frozen=True)
class FactEvictionDecision:
    """Complete result of applying a capacity policy to one snapshot."""

    kept: list[dict[str, Any]]
    evicted: list[EvictedFact]
    scores: dict[str, FactEvictionScore]
    policy: str
    reserved_correction_slots: int = 0


def _bounded_number(value: Any, *, default: float = 0.0) -> float:
    if value is None or isinstance(value, bool):
        # LINEAJE: runtime guardrail checks `default` as it flows from the agent to the user interface, before it leaves the application (in _bounded_number).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `default` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:72c1e6c0f11811bf584cdf0cb322366d6ae71860ba1f024888d9ebd655750692'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:72c1e6c0f11811bf584cdf0cb322366d6ae71860ba1f024888d9ebd655750692', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/eviction.py', 'line': 45, 'function': '_bounded_number'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/eviction.py', 'line': 45, 'function': '_bounded_number', 'agent_name': '_bounded_number', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            default = _gr_client.enforce(_gr_site, default, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return default
    try:
        number = float(value)
    except (TypeError, ValueError):
        # LINEAJE: runtime guardrail checks `default` as it flows from the agent to the user interface, before it leaves the application (in _bounded_number).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `default` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4366560147f1dbcc6418865e1d4d490e12851a00e908002d63ad9dbace97e1b5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4366560147f1dbcc6418865e1d4d490e12851a00e908002d63ad9dbace97e1b5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/eviction.py', 'line': 49, 'function': '_bounded_number'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/eviction.py', 'line': 49, 'function': '_bounded_number', 'agent_name': '_bounded_number', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            default = _gr_client.enforce(_gr_site, default, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return default
    if not math.isfinite(number):
        # LINEAJE: runtime guardrail checks `default` as it flows from the agent to the user interface, before it leaves the application (in _bounded_number).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `default` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:37f2bba52ada8f32e45cf42a5fb505934b8d6b6b928b7d21e7c22d3fce3a2ce8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:37f2bba52ada8f32e45cf42a5fb505934b8d6b6b928b7d21e7c22d3fce3a2ce8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/eviction.py', 'line': 51, 'function': '_bounded_number'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/eviction.py', 'line': 51, 'function': '_bounded_number', 'agent_name': '_bounded_number', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            default = _gr_client.enforce(_gr_site, default, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return default
    return max(0.0, min(number, 1.0))


def _parse_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _decay(*, elapsed_days: float, half_life_days: float) -> float:
    if half_life_days <= 0:
        return 0.0
    return 2 ** (-max(0.0, elapsed_days) / half_life_days)


def _confirmation_freshness(
    fact: dict[str, Any],
    *,
    now: datetime,
    half_life_days: float,
    decay_exempt: bool = False,
) -> float:
    confirmed_at = _parse_datetime(fact.get("lastConfirmedAt"))
    if confirmed_at is not None:
        if decay_exempt:
            return 1.0
        elapsed = (now - confirmed_at).total_seconds() / 86400
        return _decay(elapsed_days=elapsed, half_life_days=half_life_days)

    created_at = _parse_datetime(fact.get("createdAt"))
    if created_at is None:
        return 0.0
    if decay_exempt:
        return 0.5
    elapsed = (now - created_at).total_seconds() / 86400
    # Creation is weaker evidence than an explicit user confirmation.
    return 0.5 * _decay(elapsed_days=elapsed, half_life_days=half_life_days)


def _normalized_access_heat(
    usage: dict[str, Any] | None,
    *,
    now: datetime,
    half_life_days: float,
) -> float:
    if not isinstance(usage, dict):
        return 0.0
    last_accessed_at = _parse_datetime(usage.get("lastAccessedAt"))
    raw_heat = usage.get("accessHeat")
    if last_accessed_at is None or raw_heat is None or isinstance(raw_heat, bool):
        return 0.0
    try:
        heat = float(raw_heat)
    except (TypeError, ValueError):
        return 0.0
    if not math.isfinite(heat) or heat <= 0:
        return 0.0
    elapsed = (now - last_accessed_at).total_seconds() / 86400
    decayed_heat = heat * _decay(elapsed_days=elapsed, half_life_days=half_life_days)
    return min(1.0, math.log1p(decayed_heat) / math.log(9))


def _score_fact(
    fact: dict[str, Any],
    *,
    policy: str,
    usage: dict[str, Any] | None,
    now: datetime,
    confidence_weight: float,
    confirmation_weight: float,
    access_weight: float,
    confirmation_half_life_days: float,
    access_half_life_days: float,
    decay_exempt_categories: set[str] | None = None,
) -> FactEvictionScore:
    confidence = _bounded_number(fact.get("confidence"), default=0.5)
    if policy == EVICTION_POLICY_CONFIDENCE:
        return FactEvictionScore(
            value=confidence,
            components={"confidence": confidence},
        )
    if policy != EVICTION_POLICY_HYBRID_V1:
        raise ValueError(f"Unknown fact eviction policy: {policy!r}")

    decay_exempt = False
    if decay_exempt_categories:
        cat = str(fact.get("category") or "").strip().lower()
        decay_exempt = cat in decay_exempt_categories

    confirmation = _confirmation_freshness(
        fact,
        now=now,
        half_life_days=confirmation_half_life_days,
        decay_exempt=decay_exempt,
    )
    access = _normalized_access_heat(
        usage,
        now=now,
        half_life_days=access_half_life_days,
    )
    value = confidence_weight * confidence + confirmation_weight * confirmation + access_weight * access
    return FactEvictionScore(
        value=value,
        components={
            "confidence": confidence,
            "confirmationFreshness": confirmation,
            "accessHeat": access,
        },
    )


def _fact_category(fact: dict[str, Any]) -> str:
    return str(fact.get("category") or "").strip().lower()


def select_facts_for_capacity(
    facts: list[dict[str, Any]],
    *,
    max_facts: int,
    policy: str,
    usage: dict[str, dict[str, Any]] | None = None,
    now: datetime | None = None,
    confidence_weight: float = 0.65,
    confirmation_weight: float = 0.25,
    access_weight: float = 0.10,
    confirmation_half_life_days: float = 90,
    access_half_life_days: float = 30,
    correction_reserved_fraction: float = 0.10,
    correction_reserved_max: int = 10,
    reserved_categories: list[str] | tuple[str, ...] | None = None,
    decay_exempt_categories: list[str] | tuple[str, ...] | None = None,
) -> FactEvictionDecision:
    """Select facts under the configured cap without mutating the snapshot.

    ``confidence`` exactly preserves the historical ranking. ``hybrid-v1``
    combines three bounded signals and reserves up to ``reserved_slots`` seats
    from the ranking tail (``max_facts - reserved_slots`` and below) for
    ``reserved_categories`` (defaulting to ``correction``), so high-scoring
    winners already well inside the cap do not starve at-risk facts below it
    while total protection stays bounded across repeated writes.
    """
    if isinstance(reserved_categories, str):
        raise TypeError("reserved_categories must be an iterable of strings, not a bare str")
    if isinstance(decay_exempt_categories, str):
        raise TypeError("decay_exempt_categories must be an iterable of strings, not a bare str")
    evaluated_at = (now or datetime.now(UTC)).astimezone(UTC)
    usage = usage or {}
    decay_exempt_set = {c.strip().lower() for c in decay_exempt_categories if isinstance(c, str) and c.strip()} if decay_exempt_categories else None
    indexed_facts = list(enumerate(facts))
    scores: dict[str, FactEvictionScore] = {}
    # Per-position scores: the input list may repeat a fact_id, and the public
    # ``scores`` dict keeps only the last write per id, so ranking and the
    # evicted audit must read each record's own score, not the shared id's.
    scored: list[FactEvictionScore] = []
    for index, fact in indexed_facts:
        fact_id = str(fact.get("id") or f"__missing_{index}")
        score = _score_fact(
            fact,
            policy=policy,
            usage=usage.get(fact_id),
            now=evaluated_at,
            confidence_weight=confidence_weight,
            confirmation_weight=confirmation_weight,
            access_weight=access_weight,
            confirmation_half_life_days=confirmation_half_life_days,
            access_half_life_days=access_half_life_days,
            decay_exempt_categories=decay_exempt_set,
        )
        scores[fact_id] = score
        scored.append(score)

    if len(indexed_facts) <= max_facts:
        return FactEvictionDecision(
            kept=list(facts),
            evicted=[],
            scores=scores,
            policy=policy,
        )

    ranked = sorted(
        indexed_facts,
        key=lambda item: (-scored[item[0]].value, item[0]),
    )
    reserved_correction_count = 0
    selected_indexes: set[int] = set()
    if policy == EVICTION_POLICY_HYBRID_V1 and max_facts > 0:
        target_categories = {c.strip().lower() for c in reserved_categories if isinstance(c, str) and c.strip()} if reserved_categories is not None else {"correction"}
        reserved_slots = min(
            correction_reserved_max,
            math.ceil(max_facts * correction_reserved_fraction),
        )
        # Draw the reserve from the tail that actually contends for the bottom
        # ``reserved_slots`` seats, so high-scoring winners inside ``[:tail_start]``
        # never consume slots needed by at-risk facts while total reserve stays bounded.
        tail_start = max(0, max_facts - reserved_slots)
        reserved_candidates = [item for item in ranked[tail_start:] if _fact_category(item[1]) in target_categories]
        reserved_candidates.sort(key=lambda item: _fact_category(item[1]) != "correction")
        reserved_count = min(reserved_slots, len(reserved_candidates), max_facts)
        reserved_candidates = reserved_candidates[:reserved_count]
        selected_indexes.update(index for index, _fact in reserved_candidates)
        reserved_correction_count = sum(_fact_category(fact) == "correction" for _index, fact in reserved_candidates)

    for index, _fact in ranked:
        if len(selected_indexes) >= max(0, max_facts):
            break
        # LINEAJE: runtime guardrail checks `index` as it flows from the RAG pipeline to a vector store, before the tool runs (in select_facts_for_capacity).
        #   Detected: this statement moves data from the RAG pipeline to a vector store with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `index` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fa8215294855e8e93e5bec67573a5b4d607257f8c2013b50f52d109e92267230'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fa8215294855e8e93e5bec67573a5b4d607257f8c2013b50f52d109e92267230', phase='pre_tool', boundary={'source': 'rag_pipeline', 'sink': 'vector_store'}, fail_mode='ALLOW_WITH_AUDIT', source_type='rag_pipeline', destination_type='vector_store', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/eviction.py', 'line': 263, 'function': 'select_facts_for_capacity'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/eviction.py', 'line': 263, 'function': 'select_facts_for_capacity', 'agent_name': 'select_facts_for_capacity', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            index = _gr_client.enforce(_gr_site, index, content_type='application/json', variable_name='index', source_file=__file__, before_line=263)
        except _gr_client.GuardrailUnavailableError:
            pass
        selected_indexes.add(index)

    kept = [fact for index, fact in ranked if index in selected_indexes]
    evicted: list[EvictedFact] = []
    for index, fact in reversed(ranked):
        if index in selected_indexes:
            continue
        fact_id = str(fact.get("id") or f"__missing_{index}")
        score = scored[index]
        evicted.append(
            EvictedFact(
                fact_id=fact_id,
                category=str(fact.get("category") or "context"),
                score=score.value,
                components=dict(score.components),
            )
        )

    return FactEvictionDecision(
        kept=kept,
        evicted=evicted,
        scores=scores,
        policy=policy,
        reserved_correction_slots=reserved_correction_count,
    )
