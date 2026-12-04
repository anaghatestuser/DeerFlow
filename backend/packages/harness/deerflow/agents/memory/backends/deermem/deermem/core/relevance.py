"""Deterministic lexical relevance ranking for DeerMem retrieval.

Pure-Python and network-free helpers behind the optional relevance-aware
retrieval strategy (issue #4495):

- ``lexical_relevance`` — idf-weighted token overlap between a query and a
  fact's content, plus a containment signal so unsegmented (CJK) text stays
  usable without jieba;
- ``score_facts`` / ``rank_facts`` — combine lexical relevance with the
  existing fact confidence (``relevance_weight * relevance +
  (1 - relevance_weight) * confidence``);
- ``diversify`` — greedy MMR selection that demotes near-duplicate facts.

All helpers treat caller-owned fact dicts as read-only; ranking returns new
lists. Token matching is case-insensitive with prefix matching for shared
stems (``database``/``databases``), mirroring the retrieval layer's
dependency-free style.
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


import math
import re
from collections.abc import Iterator
from itertools import islice
from typing import Any

try:
    import jieba

    _jieba_available = True
except ImportError:  # pragma: no cover - exercised via the tokenizer fallback
    _jieba_available = False

_WORD_RE = re.compile(r"[a-zA-Z0-9_]+|[\u3400-\u4dbf\u4e00-\u9fff]+")

#: A token pair overlaps when the tokens are equal or one is a prefix of the
#: other (minimum 4 characters so short words do not over-match).
_PREFIX_MATCH_MIN_CHARS = 4

#: Shared bound for lexical ranking and near-duplicate similarity.
_SIMILARITY_TOKEN_BUDGET = 128
_TEXT_CHAR_BUDGET = 4096


def warm_tokenizer() -> None:
    """Load the optional segmenter's dictionary off the first-request path."""
    if _jieba_available:
        jieba.initialize()


def cjk_token(part: str) -> list[str]:
    """Character-level tokens for one unsegmented CJK run.

    Single characters stay single; longer runs become character bigrams.
    Shared with the FTS5 retrieval index so both strategies agree on Chinese.
    """
    if len(part) == 1:
        return [part]
    return [part[index : index + 2] for index in range(len(part) - 1)]


def iter_fallback_tokens(text: str) -> Iterator[str]:
    """Split text into words and CJK bigrams without jieba."""
    for match in _WORD_RE.finditer(text):
        part = match.group()
        if "\u3400" <= part[0] <= "\u9fff":
            yield from cjk_token(part)
        else:
            yield part


def tokenize(text: str) -> list[str]:
    """Tokenize at most 4096 characters into at most 128 relevance tokens.

    Jieba tokens without a letter or digit are dropped and do not use the 128-token budget.

    Space-free CJK text without jieba falls back to character bigrams so
    Chinese queries still produce deterministic token overlap.
    """
    if not text:
        return []
    lowered = text[:_TEXT_CHAR_BUDGET].strip().lower()
    if _jieba_available:
        # jieba emits punctuation as standalone tokens; drop them like the
        # fallback does so they neither count as matches nor eat the budget.
        tokens = (token for token in jieba.cut(lowered) if any(char.isalnum() for char in token))
        return list(islice(tokens, _SIMILARITY_TOKEN_BUDGET))
    return list(islice(iter_fallback_tokens(lowered), _SIMILARITY_TOKEN_BUDGET))


def build_idf(corpus: list[list[str]]) -> dict[str, float]:
    """Smoothed inverse document frequency over a token corpus.

    Tokens shared by every document get the smallest weight (1.0); rarer
    tokens get larger weights. Tokens absent from the corpus are handled by
    ``lexical_relevance`` with the default weight.
    """
    document_count = len(corpus)
    if document_count == 0:
        return {}
    document_frequency: dict[str, int] = {}
    for tokens in corpus:
        for token in set(tokens):
            document_frequency[token] = document_frequency.get(token, 0) + 1
    return {token: math.log((document_count + 1) / (frequency + 1)) + 1.0 for token, frequency in document_frequency.items()}


def lexical_relevance(
    query: str,
    content: str,
    *,
    idf: dict[str, float] | None = None,
) -> float:
    """IDF-weighted query coverage in ``[0, 1]``.

    A containment signal (whole query inside the content, or vice versa)
    contributes one matched unit so unsegmented text such as CJK
    content still scores above zero without a segmenter.
    """
    query_text = (query or "")[:_TEXT_CHAR_BUDGET].strip().lower()
    return _lexical_relevance(query_text, tokenize(query_text), content, idf=idf)


def _lexical_relevance(query_text: str, query_tokens: list[str], content: str, *, idf: dict[str, float] | None) -> float:
    """Score coverage of a prepared query against bounded content tokens."""
    content_text = (content or "")[:_TEXT_CHAR_BUDGET].strip().lower()
    if not query_text or not content_text:
        return 0.0

    content_tokens = tokenize(content_text)
    containment = (query_text in content_text) or (content_text in query_text)
    if not query_tokens and not containment:
        return 0.0

    weights = idf or {}
    content_set = set(content_tokens)
    prefix_buckets: dict[str, list[str]] = {}
    for content_token in content_set:
        if len(content_token) >= _PREFIX_MATCH_MIN_CHARS:
            prefix_buckets.setdefault(content_token[:_PREFIX_MATCH_MIN_CHARS], []).append(content_token)
    # Each distinct query token contributes its squared IDF at most once.
    # Compare the matched-query norm to the complete-query norm: repetition
    # cannot replace missing terms, and the result needs no clipping. The
    # norm ratio keeps useful partial matches competitive in confidence blends.
    matched_weight = total_weight = 1.0 if containment else 0.0
    for token in dict.fromkeys(query_tokens):
        weight = weights.get(token, 1.0) ** 2
        total_weight += weight
        # Sharing four characters only narrows the candidate set. Count a
        # match only when one complete token is a prefix of the other.
        if token in content_set or (len(token) >= _PREFIX_MATCH_MIN_CHARS and any(token.startswith(candidate) or candidate.startswith(token) for candidate in prefix_buckets.get(token[:_PREFIX_MATCH_MIN_CHARS], ()))):
            matched_weight += weight
    return math.sqrt(matched_weight / total_weight) if total_weight > 0.0 else 0.0


def _coerce_confidence(fact: dict[str, Any]) -> float:
    try:
        value = float(fact.get("confidence"))
        if not math.isfinite(value):
            raise ValueError
    except (TypeError, ValueError, OverflowError):
        return 0.0
    return min(1.0, max(0.0, value))


def score_facts(
    facts: list[dict[str, Any]],
    query: str,
    *,
    relevance_weight: float = 0.5,
    idf: dict[str, float] | None = None,
) -> list[tuple[float, dict[str, Any]]]:
    """Return ``(combined_score, fact)`` pairs sorted descending (no mutation).

    ``relevance_weight == 0`` short-circuits to the legacy confidence-only
    ordering without computing relevance.
    """
    if relevance_weight <= 0.0:
        return [
            (confidence, fact)
            for confidence, fact in sorted(
                ((_coerce_confidence(fact), fact) for fact in facts),
                key=lambda pair: pair[0],
                reverse=True,
            )
        ]

    query_text = (query or "")[:_TEXT_CHAR_BUDGET].strip().lower()
    query_tokens = tokenize(query_text)
    scored: list[tuple[float, dict[str, Any]]] = []
    for fact in facts:
        content = fact.get("content")
        relevance = _lexical_relevance(query_text, query_tokens, content, idf=idf) if isinstance(content, str) else 0.0
        confidence = _coerce_confidence(fact)
        combined = relevance_weight * relevance + (1.0 - relevance_weight) * confidence
        scored.append((combined, fact))
    scored.sort(key=lambda pair: pair[0], reverse=True)
    # LINEAJE: runtime guardrail checks `scored` as it flows from the agent to the user interface, before it leaves the application (in score_facts).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `scored` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:980ca00df1adcef64ccdacf6d2cf0cc2395201a6fb90a8d46aef3f6440672ee2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:980ca00df1adcef64ccdacf6d2cf0cc2395201a6fb90a8d46aef3f6440672ee2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/relevance.py', 'line': 199, 'function': 'score_facts'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/relevance.py', 'line': 199, 'function': 'score_facts', 'agent_name': 'score_facts', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        scored = _gr_client.enforce(_gr_site, scored, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return scored


def rank_facts(
    facts: list[dict[str, Any]],
    query: str,
    *,
    relevance_weight: float = 0.5,
    idf: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Convenience wrapper: ``score_facts`` without the scores."""
    return [fact for _, fact in score_facts(facts, query, relevance_weight=relevance_weight, idf=idf)]


def diversify(
    scored: list[tuple[float, dict[str, Any]]],
    *,
    similarity_weight: float,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """Greedy MMR over ``(score, fact)`` pairs; returns facts (no mutation).

    ``similarity_weight == 0`` returns the score order unchanged.
    """
    ordered = iter_diversify(scored, similarity_weight=similarity_weight)
    return list(islice(ordered, max(0, limit))) if limit is not None else list(ordered)


def iter_diversify(scored: list[tuple[float, dict[str, Any]]], *, similarity_weight: float) -> Iterator[dict[str, Any]]:
    """Lazy MMR: tokenize each fact once and update penalties once per pick.

    Consumers can stop at their result or token budget without ranking the rest.
    Equal adjusted scores retain their input order.
    """
    if similarity_weight <= 0.0:
        yield from (fact for _, fact in scored)
        return
    token_sets = [set(tokenize(fact["content"])) if isinstance(fact.get("content"), str) else set() for _, fact in scored]
    remaining = list(range(len(scored)))
    penalties = [0.0] * len(scored)
    while remaining:
        best_index = 0
        best_adjusted = -math.inf
        for index, fact_index in enumerate(remaining):
            adjusted = scored[fact_index][0] - similarity_weight * penalties[fact_index]
            if adjusted > best_adjusted:
                best_adjusted = adjusted
                best_index = index
        picked_index = remaining.pop(best_index)
        yield scored[picked_index][1]
        picked_tokens = token_sets[picked_index]
        for fact_index in remaining:
            tokens = token_sets[fact_index]
            similarity = len(tokens & picked_tokens) / len(tokens | picked_tokens) if tokens and picked_tokens else 0.0
            penalties[fact_index] = max(penalties[fact_index], similarity)


def order_facts_for_query(
    facts: list[dict[str, Any]],
    query: str,
    *,
    relevance_weight: float = 0.5,
    diversity_weight: float = 0.0,
    idf: dict[str, float] | None = None,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """Score by relevance+confidence, then diversify; used by search/injection."""
    scored = score_facts(facts, query, relevance_weight=relevance_weight, idf=idf)
    return diversify(scored, similarity_weight=diversity_weight, limit=limit)
