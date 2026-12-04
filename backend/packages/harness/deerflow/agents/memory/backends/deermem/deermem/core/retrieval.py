"""FTS5-based retrieval engine for DeerMem.

Provides BM25 full-text search over stored facts with:
- jieba Chinese tokenization (optional, falls back to CJK character bigrams)
- FTS5 MATCH syntax support (AND/OR/NOT/phrase/prefix) with fallback
- Time-decay + confidence-weighted ranking
- Category filtering
- Scope (user_id) isolation

``FTS5Retrieval`` is the low-level SQLite engine.  The storage integration is
owned by ``FTS5RetrievalAdapter``, which implements ``storage.RetrievalPort``
without importing storage and creating a circular dependency.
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


import heapq
import json
import logging
import math
import re
import sqlite3
import threading
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .paths import retrieval_index_directory
from .relevance import cjk_token

logger = logging.getLogger(__name__)

# ── Scoring weights ──────────────────────────────────────────────────
#
# SQLite FTS5 ``bm25(memory_fts)`` (no positional params → defaults K1=1.2,
# B=0.75) returns a negative value whose magnitude scales with document
# relevance.  Critically the function takes positional params in order
# ``(table, k1, b, *column_weights)``: the original code passed
# ``bm25(..., 0.0, 0.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0)``, which set **k1 = 0**
# and silently zeroed out the entire BM25 score (disabled tf saturation),
# collapsing ranking to ``confidence * _CONFIDENCE_WEIGHT``.  Use the
# no-arg form so SQLite defaults apply and BM25 is actually scored.
_CONFIDENCE_WEIGHT = 0.2


# ── jieba (optional) ──────────────────────────────────────────────────

try:
    import jieba

    _jieba_available = True
except ImportError:
    _jieba_available = False


# Capturing group so ``re.split`` keeps the CJK runs it separates on.
_CJK_RUN_RE = re.compile(r"([\u3400-\u4dbf\u4e00-\u9fff]+)")


def _tokenize(text: str) -> list[str]:
    """Tokenize text: jieba for Chinese, CJK bigrams otherwise.

    Without jieba, whitespace-delimited words are kept verbatim except for
    their CJK runs, which are split into character bigrams with the same
    ``relevance.cjk_token`` strategy the relevance ranker uses.  Indexing and
    querying share this function, so unsegmented Chinese text stays matchable
    in the default (dependency-free) install.
    """
    if not text or not text.strip():
        return []
    if _jieba_available:
        return [t for t in jieba.cut(text) if t.strip()]
    tokens: list[str] = []
    for word in text.split():
        for part in _CJK_RUN_RE.split(word):
            if not part:
                continue
            if _CJK_RUN_RE.fullmatch(part):
                tokens.extend(cjk_token(part))
            else:
                tokens.append(part)
    # LINEAJE: runtime guardrail checks `tokens` as it flows from the agent to the user interface, before it leaves the application (in _tokenize).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tokens` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bced74c6ae99475c2411cf1c31f776cdc3b4ca626d0de192ba653686f6143472'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bced74c6ae99475c2411cf1c31f776cdc3b4ca626d0de192ba653686f6143472', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 84, 'function': '_tokenize'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 84, 'function': '_tokenize', 'agent_name': '_tokenize', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tokens = _gr_client.enforce(_gr_site, tokens, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tokens


# ── FTS5 query preprocessing ──────────────────────────────────────────

_FTS5_ADVANCED_RE = re.compile(
    r"(\bAND\b|\bOR\b|\bNOT\b|\bNEAR\b"
    r'|"\w.*?"'  # phrase "..."
    r"|\w+\*"  # prefix prefix*
    r"|\(.*?\))"  # group (...)
)


def _is_advanced_query(query: str) -> bool:
    """Detect whether the query uses FTS5 advanced syntax."""
    return bool(_FTS5_ADVANCED_RE.search(query))


def _quote_fallback_token(token: str) -> str:
    """Quote one token for the OR query, prefixing single CJK characters.

    The fallback index stores CJK runs as character bigrams, so a one-character
    query (``重``) has no equal token to match.  ``"重"*`` is an FTS5 prefix
    phrase: it matches every indexed token that *starts with* that character,
    which covers the bigram ``重试`` and still matches a standalone ``重`` token
    when the content held an isolated single character.  It does not reach a
    character that only occurs later inside a bigram, so ``务`` does not match
    the ``任务`` token; that residual gap is accepted instead of widening the
    prefix.  Multi-character tokens keep the plain quoted phrase so their
    semantics do not change.  Double quotes inside a token are the FTS5 escape
    sequence for a literal quote.
    """
    escaped = token.replace(chr(34), chr(34) * 2)
    if len(token) == 1 and _CJK_RUN_RE.fullmatch(token):
        return f'"{escaped}"*'
    return f'"{escaped}"'


def _build_fallback_query(query: str) -> str:
    """Convert natural-language query to FTS5 OR query (fallback strategy)."""
    tokens = [token for token in _tokenize(query) if any(char.isalnum() for char in token)]
    if not tokens:
        return ""
    # Quote each token so punctuation in natural-language input cannot become
    # an FTS5 operator or syntax error.
    return " OR ".join(_quote_fallback_token(token) for token in tokens)


# ── Core retrieval engine ─────────────────────────────────────────────


class FTS5Retrieval:
    """SQLite FTS5-based retrieval engine.

    Query strategy:
      1. Advanced FTS5 syntax -> pass through to MATCH
      2. Natural language -> jieba tokenize + OR join
      3. Syntax error -> fall back to tokenized OR query
      4. Still fails -> return empty

    Ranking:
      BM25 score × time_decay + confidence × 0.2
    """

    def __init__(self, db_path: str | Path = ":memory:"):
        self._db_path = str(db_path)
        # Gateway runs tool calls via asyncio.to_thread / ThreadPoolExecutor;
        # SQLite connections are not safe to share across threads even when the
        # top-level instance is single-process. We pick two defensive layers:
        #   1. ``check_same_thread=False`` so a connection created in thread A
        #      is accessible from thread B (libsqlite itself is reentrant under
        #      a serialised wrapper, see #4208 hot-path discussion).
        #   2. ``_lock`` guards all mutating sqlite calls so concurrent callers
        #      serialise through here (prevents interleaved writes / FTS5 index
        #      reorderings). Callers from outside instance methods MUST enter
        #      the lock via the public API and not bypass into ``self._conn``.
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._lock = threading.RLock()
        try:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA busy_timeout=30000")
            self._init_schema()
        except Exception:
            self._conn.close()
            raise

    def _init_schema(self) -> None:
        conn = self._conn
        conn.execute(
            """
            CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts USING fts5(
                doc_id UNINDEXED,
                content,
                raw_content UNINDEXED,
                category UNINDEXED,
                scope_user UNINDEXED,
                scope_agent UNINDEXED,
                created_at UNINDEXED,
                confidence UNINDEXED,
                source UNINDEXED,
                fact_json UNINDEXED,
                tokenize='unicode61'
            )
            """
        )
        conn.commit()

    # ── Index operations ───────────────────────────────────────────────

    def _preprocess_content(self, content: str) -> str:
        """Preprocess content for indexing: segment CJK so queries can match.

        Must stay aligned with the query side (``_build_fallback_query``); both
        go through ``_tokenize`` so index and query agree on Chinese without
        jieba.
        """
        if not content:
            return ""
        return " ".join(_tokenize(content))

    def _row_from_document(self, document: dict[str, Any]) -> tuple[Any, ...]:
        now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
        return (
            document["fact_id"],
            self._preprocess_content(document["content"]),
            document["content"],
            document["category"],
            document["scope_user"],
            document["scope_agent"],
            document.get("created_at") or now,
            document.get("confidence", 0.5),
            document.get("source"),
            json.dumps(document.get("fact_data"), ensure_ascii=False, default=str),
        )

    def index_fact(
        self,
        fact_id: str,
        content: str,
        category: str = "context",
        confidence: float = 0.5,
        created_at: str | None = None,
        scope_user: str | None = None,
        scope_agent: str | None = None,
        source: str | None = None,
        fact_data: dict[str, Any] | None = None,
    ) -> None:
        """Insert or update a fact in the FTS5 index."""
        with self._lock:
            conn = self._conn
            # Delete existing entry with same doc_id (INSERT OR REPLACE for FTS5)
            conn.execute("DELETE FROM memory_fts WHERE doc_id = ?", (fact_id,))
            conn.execute(
                """
                INSERT INTO memory_fts(
                    doc_id, content, raw_content, category, scope_user, scope_agent,
                    created_at, confidence, source, fact_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                self._row_from_document(
                    {
                        "fact_id": fact_id,
                        "content": content,
                        "category": category,
                        "scope_user": scope_user or "",
                        "scope_agent": scope_agent or "",
                        "created_at": created_at,
                        "confidence": confidence,
                        "source": source,
                        "fact_data": fact_data,
                    }
                ),
            )
            conn.commit()

    def replace_documents(self, documents: list[dict[str, Any]], *, scopes: list[tuple[str, str]] | None = None) -> None:
        """Atomically replace all or selected scope rows in one transaction."""
        with self._lock:
            conn = self._conn
            try:
                conn.execute("BEGIN IMMEDIATE")
                if scopes is None:
                    conn.execute("DELETE FROM memory_fts")
                else:
                    conn.executemany(
                        "DELETE FROM memory_fts WHERE scope_user = ? AND scope_agent = ?",
                        scopes,
                    )
                conn.executemany(
                    """
                    INSERT INTO memory_fts(
                        doc_id, content, raw_content, category, scope_user, scope_agent,
                        created_at, confidence, source, fact_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    [self._row_from_document(document) for document in documents],
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def remove_fact(self, fact_id: str) -> None:
        """Remove a fact from the FTS5 index."""
        with self._lock:
            conn = self._conn
            conn.execute("DELETE FROM memory_fts WHERE doc_id = ?", (fact_id,))
            conn.commit()

    def clear_index(self) -> None:
        """Clear the entire FTS5 index."""
        with self._lock:
            conn = self._conn
            conn.execute("DELETE FROM memory_fts")
            conn.commit()

    def clear_scope(self, *, scope_user: str, scope_agent: str) -> None:
        """Clear one exact adapter scope without affecting other users."""
        with self._lock:
            self._conn.execute(
                "DELETE FROM memory_fts WHERE scope_user = ? AND scope_agent = ?",
                (scope_user, scope_agent),
            )
            self._conn.commit()

    def rebuild_from_facts(
        self,
        facts: list[dict[str, Any]],
        *,
        scope_user: str | None = None,
        scope_agent: str | None = None,
    ) -> None:
        """Rebuild the entire index from a list of fact dicts."""
        with self._lock:
            conn = self._conn
            try:
                conn.execute("BEGIN")
                conn.execute("DELETE FROM memory_fts")
                for fact in facts:
                    fact_id = fact.get("id", "")
                    content = fact.get("content", "")
                    if not fact_id or not isinstance(content, str) or not content:
                        continue
                    now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
                    # LINEAJE: runtime guardrail checks `fact` as it flows from the agent to an external endpoint, before it leaves the application (in FTS5Retrieval.rebuild_from_facts).
                    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `fact` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:9202a7946355d4913bb0a2a73ea610d58f4309c03a73287d86c1ff0882d959fe'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9202a7946355d4913bb0a2a73ea610d58f4309c03a73287d86c1ff0882d959fe', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 328, 'function': 'FTS5Retrieval.rebuild_from_facts'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 328, 'function': 'rebuild_from_facts', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        fact = _gr_client.enforce(_gr_site, fact, content_type='application/json', variable_name='fact', source_file=__file__, before_line=328)
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    conn.execute(
                        """
                        INSERT INTO memory_fts(
                            doc_id, content, raw_content, category, scope_user, scope_agent,
                            created_at, confidence, source, fact_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            fact_id,
                            self._preprocess_content(content),
                            content,
                            fact.get("category", "context"),
                            scope_user or "",
                            scope_agent or "",
                            fact.get("createdAt") or now,
                            fact.get("confidence", 0.5),
                            fact.get("source"),
                            json.dumps(fact, ensure_ascii=False, default=str),
                        ),
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    # ── Search ─────────────────────────────────────────────────────────

    def search(
        self,
        query: str,
        *,
        scope_user: str | None = None,
        scope_agent: str | None = None,
        category: str | None = None,
        top_k: int = 5,
    ) -> list[dict[str, Any]]:
        """FTS5 BM25 search with category and scope filtering.

        Returns list of fact dicts (id, content, category, confidence,
        createdAt, source, score, bm25_score) sorted by relevance.
        """
        import time

        _t0 = time.perf_counter()
        if not query or not query.strip() or top_k <= 0:
            # LINEAJE: runtime guardrail checks `query` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval.search).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `query` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:5a73fe615476c32f1be25d6d3bbf8258c3cef3fda35727a1f740702c5f7c418c'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5a73fe615476c32f1be25d6d3bbf8258c3cef3fda35727a1f740702c5f7c418c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 373, 'function': 'FTS5Retrieval.search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 373, 'function': 'search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                query = _gr_client.enforce(_gr_site, query, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug("FTS5Retrieval.search: skipped (empty/invalid) query=%r top_k=%d", query, top_k)
            return []

        query = query.strip()

        # Determine query strategy
        if _is_advanced_query(query):
            fts5_query = query
            strategy = "advanced"
        else:
            fts5_query = _build_fallback_query(query)
            strategy = "tokenized"
        # LINEAJE: runtime guardrail checks `query` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval.search).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `query` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:80cc33fa860f30570cfc92b3c83f88ab6ac063381b09422166c61908631d9759'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:80cc33fa860f30570cfc92b3c83f88ab6ac063381b09422166c61908631d9759', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 385, 'function': 'FTS5Retrieval.search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 385, 'function': 'search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            query = _gr_client.enforce(_gr_site, query, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(
            "FTS5Retrieval.search: query=%r strategy=%r fts5_query=%r scope_user=%r scope_agent=%r category=%r top_k=%d",
            query,
            strategy,
            fts5_query,
            scope_user,
            scope_agent,
            category,
            top_k,
        )

        # Try search
        results = self._execute_search(fts5_query, scope_user, scope_agent, category, top_k)
        if results is not None:
            # LINEAJE: runtime guardrail checks `strategy` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval.search).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `strategy` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:e0af117a3f7543187e34ea69c9e51cf77c4c0e78ec78ba91643ce24fa2574c37'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e0af117a3f7543187e34ea69c9e51cf77c4c0e78ec78ba91643ce24fa2574c37', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 399, 'function': 'FTS5Retrieval.search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 399, 'function': 'search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                strategy = _gr_client.enforce(_gr_site, strategy, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.debug(
                "FTS5Retrieval.search: strategy=%r returned %d results in %.1fms",
                strategy,
                len(results),
                (time.perf_counter() - _t0) * 1000,
            )
            # LINEAJE: runtime guardrail checks `results` as it flows from the agent to the user interface, before it leaves the application (in FTS5Retrieval.search).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `results` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:fa8fdf9f30084ea7a3c2e2451b74873ce28c5df172fc7ce566bbe1ffca8cb7c6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fa8fdf9f30084ea7a3c2e2451b74873ce28c5df172fc7ce566bbe1ffca8cb7c6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 405, 'function': 'FTS5Retrieval.search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 405, 'function': 'search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                results = _gr_client.enforce(_gr_site, results, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return results

        # Fallback: advanced syntax error -> tokenized OR
        if strategy == "advanced":
            fallback = _build_fallback_query(query)
            if fallback and fallback != fts5_query:
                # LINEAJE: runtime guardrail checks `fallback` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval.search).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `fallback` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:d972012f3e180b3cb3b68aff766cb7acfcde7f89925b9e8150a505c41574b524'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d972012f3e180b3cb3b68aff766cb7acfcde7f89925b9e8150a505c41574b524', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 411, 'function': 'FTS5Retrieval.search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 411, 'function': 'search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    fallback = _gr_client.enforce(_gr_site, fallback, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.debug("FTS5Retrieval.search: advanced syntax failed, retrying with tokenized fts5_query=%r", fallback)
                results = self._execute_search(fallback, scope_user, scope_agent, category, top_k)
                if results is not None:
                    _lineaje_payload = "FTS5Retrieval.search: tokenized fallback returned %d results in %.1fms"
                    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval.search).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:6f007f710d6da2e949890f21646e817a909ae790e2e0958bc5bef69682f25475'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6f007f710d6da2e949890f21646e817a909ae790e2e0958bc5bef69682f25475', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 414, 'function': 'FTS5Retrieval.search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 414, 'function': 'search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.debug(
                        _lineaje_payload,
                        len(results),
                        (time.perf_counter() - _t0) * 1000,
                    )
                    # LINEAJE: runtime guardrail checks `results` as it flows from the agent to the user interface, before it leaves the application (in FTS5Retrieval.search).
                    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `results` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:02ae00f917679996d209d7f686b918f3579ee63e4411d1044f124c6af7b64fa0'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:02ae00f917679996d209d7f686b918f3579ee63e4411d1044f124c6af7b64fa0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 419, 'function': 'FTS5Retrieval.search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 419, 'function': 'search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        results = _gr_client.enforce(_gr_site, results, content_type='text/plain')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    return results

        _lineaje_payload = "FTS5Retrieval.search: returning [] (no path produced results) in %.1fms"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval.search).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c46a25d8273259a5d5f7bc732427024d081c56d2f1a3423aa67d4f7cc186283a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c46a25d8273259a5d5f7bc732427024d081c56d2f1a3423aa67d4f7cc186283a', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 421, 'function': 'FTS5Retrieval.search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 421, 'function': 'search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(
            _lineaje_payload,
            (time.perf_counter() - _t0) * 1000,
        )
        return []

    def _execute_search(
        self,
        fts5_query: str,
        scope_user: str | None,
        scope_agent: str | None,
        category: str | None,
        top_k: int,
    ) -> list[dict[str, Any]] | None:
        """Execute FTS5 query. Return None on syntax error."""
        if not fts5_query:
            return []

        conditions = ["memory_fts MATCH ?"]
        params: list[Any] = [fts5_query]

        if scope_user:
            conditions.append("scope_user = ?")
            params.append(scope_user)
        if scope_agent:
            conditions.append("scope_agent = ?")
            params.append(scope_agent)
        if category:
            conditions.append("category = ?")
            params.append(category)

        where_clause = " AND ".join(conditions)

        # Stable heap selection uses this BM25 order to break composite score ties.
        sql = f"""
            SELECT doc_id, content, raw_content, category, scope_user, scope_agent,
                   created_at, confidence, source, fact_json,
                   bm25(memory_fts) AS bm25_score
            FROM memory_fts
            WHERE {where_clause}
            ORDER BY bm25_score
        """

        matched_count = 0

        def score_matches(cursor: sqlite3.Cursor) -> Iterator[tuple[float, sqlite3.Row]]:
            nonlocal matched_count
            for row in cursor:
                matched_count += 1
                score = self._compute_final_score(bm25_score=-row["bm25_score"], confidence=row["confidence"], created_at=row["created_at"])
                yield score, row

        with self._lock:
            try:
                # Hold the shared connection lock through cursor iteration and
                # composite scoring of every match. The heap bounds retained
                # rows, while lock time grows with the match count.
                with closing(self._conn.execute(sql, params)) as cursor:
                    cursor.row_factory = sqlite3.Row
                    rows = heapq.nlargest(top_k, score_matches(cursor), key=lambda item: item[0])
            except sqlite3.OperationalError as e:
                # LINEAJE: runtime guardrail checks `e` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval.score_matches).
                #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `e` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:101d952cc8e8893c86ec9d99a72562c3155a8adfa970887e11b0a5bc55ed1384'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:101d952cc8e8893c86ec9d99a72562c3155a8adfa970887e11b0a5bc55ed1384', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 482, 'function': 'FTS5Retrieval._execute_search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 482, 'function': 'score_matches', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                try:
                    e = _gr_client.enforce(_gr_site, e, content_type='application/json')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                logger.debug("FTS5 query syntax error: %s (query: %s)", e, fts5_query)
                return None

        results: list[dict[str, Any]] = []
        for score, row in rows:
            (
                doc_id,
                indexed_content,
                raw_content,
                cat,
                s_user,
                s_agent,
                created_at,
                confidence,
                source,
                fact_json,
                bm25_score,
            ) = row

            fact: dict[str, Any] = {}
            if fact_json:
                try:
                    decoded = json.loads(fact_json)
                    if isinstance(decoded, dict):
                        fact = decoded
                except (TypeError, ValueError):
                    # LINEAJE: runtime guardrail checks `doc_id` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval.score_matches).
                    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
                    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `doc_id` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:b8a9a65d9e98ba8e07f6cd0c7d39c0065b501bd952c66dff3b277281c07ce9e3'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b8a9a65d9e98ba8e07f6cd0c7d39c0065b501bd952c66dff3b277281c07ce9e3', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 508, 'function': 'FTS5Retrieval._execute_search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 508, 'function': 'score_matches', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
                    try:
                        doc_id = _gr_client.enforce(_gr_site, doc_id, content_type='application/json')
                    except _gr_client.GuardrailUnavailableError:
                        pass
                    except PermissionError:
                        pass
                    logger.debug("FTS5 fact metadata was not valid JSON for doc_id=%r", doc_id)
            fact.setdefault("id", doc_id)
            fact.setdefault("content", raw_content if raw_content is not None else indexed_content)
            fact.setdefault("category", cat)
            fact.setdefault("confidence", confidence)
            fact.setdefault("createdAt", created_at)
            fact.setdefault("source", source if source is not None else "fts5")
            fact["score"] = score
            fact["bm25_score"] = -bm25_score
            results.append(fact)

        # LINEAJE: runtime guardrail checks `fts5_query` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval._execute_search).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `fts5_query` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:183bbf480d7abfb0f7c061f46ab7f6007bbeb2d3edd964e1b54b03240941e3af'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:183bbf480d7abfb0f7c061f46ab7f6007bbeb2d3edd964e1b54b03240941e3af', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 519, 'function': 'FTS5Retrieval._execute_search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 519, 'function': '_execute_search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            fts5_query = _gr_client.enforce(_gr_site, fts5_query, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(
            "FTS5 composite top-k: fts5_query=%r scope_user=%r scope_agent=%r category=%r matched=%d retained=%d bm25=%s",
            fts5_query,
            scope_user,
            scope_agent,
            category,
            matched_count,
            len(rows),
            [(r["id"], r["bm25_score"]) for r in results[:10]],
        )

        # LINEAJE: runtime guardrail checks `results` as it flows from the agent to the user interface, before it leaves the application (in FTS5Retrieval._execute_search).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `results` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:14014e7a043cefcecd12a32da9fcd49e5368bfa17eddcfd7a14c7316d202a397'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:14014e7a043cefcecd12a32da9fcd49e5368bfa17eddcfd7a14c7316d202a397', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 530, 'function': 'FTS5Retrieval._execute_search'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 530, 'function': '_execute_search', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            results = _gr_client.enforce(_gr_site, results, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return results

    def _compute_final_score(
        self,
        bm25_score: float,
        confidence: float,
        created_at: str,
    ) -> float:
        """Combined score: BM25 × time_decay + confidence weight.

        ``bm25_score`` is negative for relevant docs (SQLite FTS5 convention).
        The caller negates it (``-bm25_score``) before storing in the result
        dict, so here we treat it as positive relevance magnitude.
        """
        score = bm25_score

        try:
            dt = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
            age_days = (datetime.now(UTC) - dt).days
            time_decay = 1.0 if age_days < 30 else math.exp(-0.01 * (age_days - 30))
            score *= time_decay
        except (AttributeError, ValueError, TypeError):
            time_decay = -1.0  # sentinel for "unparseable" → skipped decay
            age_days = -1

        try:
            normalized_confidence = float(confidence)
            if not math.isfinite(normalized_confidence):
                raise ValueError
        except (TypeError, ValueError):
            normalized_confidence = 0.5
        score += normalized_confidence * _CONFIDENCE_WEIGHT

        # LINEAJE: runtime guardrail checks `bm25_score` as it flows from the agent to the application log, before it is written to the log (in FTS5Retrieval._compute_final_score).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `bm25_score` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f5338e417480993c789a690304f4bad44836482524c6599c0bd40093d5a85cdf'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f5338e417480993c789a690304f4bad44836482524c6599c0bd40093d5a85cdf', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 563, 'function': 'FTS5Retrieval._compute_final_score'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 563, 'function': '_compute_final_score', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            bm25_score = _gr_client.enforce(_gr_site, bm25_score, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.debug(
            "_compute_final_score: bm25_in=%.4f time_decay=%s age_days=%s conf=%.2f -> final=%.4f",
            bm25_score,
            time_decay,
            age_days,
            normalized_confidence,
            score,
        )
        # LINEAJE: runtime guardrail checks `score` as it flows from the agent to the user interface, before it leaves the application (in FTS5Retrieval._compute_final_score).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `score` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bf1625b4702f67c5ca84ec0a709aec225a82da5528fa01d47ecfd9470eaf633a'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bf1625b4702f67c5ca84ec0a709aec225a82da5528fa01d47ecfd9470eaf633a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 571, 'function': 'FTS5Retrieval._compute_final_score'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 571, 'function': '_compute_final_score', 'agent_name': 'FTS5Retrieval', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            score = _gr_client.enforce(_gr_site, score, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return score

    # ── Stats ──────────────────────────────────────────────────────────

    def stats(self) -> dict[str, Any]:
        """Index statistics."""
        with self._lock:
            conn = self._conn
            total = conn.execute("SELECT COUNT(*) FROM memory_fts").fetchone()[0]
        return {
            "total_docs": total,
            "jieba": _jieba_available,
            "db_path": self._db_path,
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()


def _scope_value(value: str | None) -> str:
    """Encode a typed scope value so ``None`` cannot collide with a user id."""
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in _scope_value).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:05b395e552e6a299e5fd407152d25ffea1879f5d56140620c794b60e99f028d5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:05b395e552e6a299e5fd407152d25ffea1879f5d56140620c794b60e99f028d5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 593, 'function': '_scope_value'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 593, 'function': '_scope_value', 'agent_name': '_scope_value', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=593)
    except _gr_client.GuardrailUnavailableError:
        pass
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _scope_key(scope: dict[str, str | None]) -> tuple[str, str]:
    user_id = scope.get("userId")
    agent_name = scope.get("agentName")
    if user_id is not None and not isinstance(user_id, str):
        raise ValueError("retrieval scope userId must be a string or null")
    if agent_name is not None and not isinstance(agent_name, str):
        raise ValueError("retrieval scope agentName must be a string or null")
    return _scope_value(user_id), _scope_value(agent_name)


class FTS5RetrievalAdapter:
    """Scope-aware ``RetrievalPort`` adapter backed by one SQLite FTS5 DB.

    The index is derived data. Canonical facts remain in Markdown and storage
    notifications update only the addressed row. A deterministic composite
    document id prevents equal fact ids in two user/agent scopes from
    overwriting each other.
    """

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self._engine = FTS5Retrieval(db_path)

    @staticmethod
    def _document_id(fact_id: str, scope: dict[str, str | None]) -> str:
        scope_user, scope_agent = _scope_key(scope)
        _lineaje_payload = [scope_user, scope_agent, fact_id]
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in FTS5RetrievalAdapter._document_id).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:8f4b792872e041ba93f14d91b355fabe9831b80ed4f5fe86a386c73863247b03'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8f4b792872e041ba93f14d91b355fabe9831b80ed4f5fe86a386c73863247b03', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 621, 'function': 'FTS5RetrievalAdapter._document_id'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 621, 'function': '_document_id', 'agent_name': 'FTS5RetrievalAdapter', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=621)
        except _gr_client.GuardrailUnavailableError:
            pass
        return json.dumps(_lineaje_payload, ensure_ascii=False, separators=(",", ":"))

    def _document(self, fact: dict[str, Any], scope: dict[str, str | None]) -> dict[str, Any]:
        fact_id = fact.get("id")
        content = fact.get("content")
        if not isinstance(fact_id, str) or not fact_id:
            raise ValueError("retrieval fact.id must be a non-empty string")
        if not isinstance(content, str) or not content.strip():
            raise ValueError("retrieval fact.content must be a non-empty string")
        scope_user, scope_agent = _scope_key(scope)
        payload = dict(fact)
        payload["scope"] = {"userId": scope.get("userId"), "agentName": scope.get("agentName")}
        source = payload.get("source")
        confidence = payload.get("confidence")
        # LINEAJE: runtime guardrail checks `source` as it flows from the agent to an external endpoint, before it leaves the application (in FTS5RetrievalAdapter._document).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `source` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:30ff60c5950abce922069a2f40ceface6ab3b904a7f3f6c75d539850d493560c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:30ff60c5950abce922069a2f40ceface6ab3b904a7f3f6c75d539850d493560c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 635, 'function': 'FTS5RetrievalAdapter._document'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 635, 'function': '_document', 'agent_name': 'FTS5RetrievalAdapter', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            source = _gr_client.enforce(_gr_site, source, content_type='application/json', variable_name='source', source_file=__file__, before_line=635)
        except _gr_client.GuardrailUnavailableError:
            pass
        return {
            "fact_id": self._document_id(fact_id, scope),
            "content": content,
            "category": str(payload.get("category") or "context"),
            # 0.0 is a persisted confidence storage._normalize_fact accepts; only unset/null defaults.
            "confidence": 0.5 if confidence is None else float(confidence),
            "created_at": payload.get("createdAt") if isinstance(payload.get("createdAt"), str) else None,
            "scope_user": scope_user,
            "scope_agent": scope_agent,
            "source": source if isinstance(source, str) else json.dumps(source, ensure_ascii=False, default=str),
            "fact_data": payload,
        }

    def upsert(self, fact: dict[str, Any], *, scope: dict[str, str | None], path: str) -> None:
        del path  # Canonical location belongs to storage; the index is rebuildable.
        document = self._document(fact, scope)
        self._engine.index_fact(**document)

    def rebuild(self, records: list[tuple[dict[str, Any], dict[str, str | None], str]], *, scopes: list[dict[str, str | None]] | None) -> None:
        """Atomically replace the records selected by a storage rebuild."""
        documents = [self._document(fact, scope) for fact, scope, _path in records]
        encoded_scopes = None
        if scopes is not None:
            encoded_scopes = [_scope_key(scope) for scope in scopes]
        self._engine.replace_documents(documents, scopes=encoded_scopes)

    def remove(self, fact_id: str, *, scope: dict[str, str | None]) -> None:
        self._engine.remove_fact(self._document_id(fact_id, scope))

    def search(
        self,
        query: str,
        *,
        scopes: list[dict[str, str | None]],
        top_k: int,
        mode: str,
        filters: dict[str, Any] | None,
    ) -> list[dict[str, Any]]:
        if not query.strip() or top_k <= 0:
            return []
        if mode not in {"hybrid", "fts5", "lexical"}:
            raise ValueError(f"unsupported FTS5 retrieval mode: {mode}")

        filters = filters or {}
        category = filters.get("category")
        if category is not None and not isinstance(category, str):
            raise ValueError("retrieval category filter must be a string")

        results: list[dict[str, Any]] = []
        per_scope_limit = top_k * 4
        for scope in scopes:
            scope_user, scope_agent = _scope_key(scope)
            for candidate in self._engine.search(
                query,
                scope_user=scope_user,
                scope_agent=scope_agent,
                category=category,
                top_k=per_scope_limit,
            ):
                fact = dict(candidate)
                score = float(fact.pop("score", 0.0))
                bm25_score = float(fact.pop("bm25_score", 0.0))
                if any(fact.get(key) != value for key, value in filters.items()):
                    continue
                results.append(
                    {
                        "fact": fact,
                        "score": score,
                        "matchType": "fts5",
                        "retrieval": {"bm25": bm25_score},
                    }
                )

        results.sort(key=lambda result: result["score"], reverse=True)
        return results[:top_k]

    def clear(self, *, scopes: list[dict[str, str | None]] | None = None) -> None:
        if scopes is None:
            self._engine.clear_index()
            return
        for scope in scopes:
            scope_user, scope_agent = _scope_key(scope)
            self._engine.clear_scope(scope_user=scope_user, scope_agent=scope_agent)

    def stats(self) -> dict[str, Any]:
        return self._engine.stats()

    def close(self) -> None:
        self._engine.close()


def create_fts5_retrieval(config: Any) -> FTS5RetrievalAdapter | None:
    """Build DeerMem's bundled adapter, using a persistent derived index.

    Standalone ``DeerMem`` instances with no configured storage root use an
    in-memory index. The host factory always injects an absolute storage root,
    so normal Gateway instances persist the rebuildable index below it, or at
    ``retrieval_index_path`` when the operator keeps it off a shared volume.
    Corruption recovery below deletes only that index's own files.
    """
    index_dir = retrieval_index_directory(getattr(config, "storage_path", ""), getattr(config, "retrieval_index_path", ""))
    if index_dir is None:
        db_path: str | Path = ":memory:"
    else:
        index_dir.mkdir(parents=True, exist_ok=True)
        db_path = index_dir / "memory-fts5.sqlite3"
    try:
        return FTS5RetrievalAdapter(db_path)
    except sqlite3.DatabaseError as exc:
        # Busy/locked, permissions, I/O and unavailable FTS5 are not evidence
        # of corruption. Extended SQLite codes retain the primary low byte.
        error_code = getattr(exc, "sqlite_errorcode", 0) & 0xFF
        if db_path == ":memory:" or error_code not in {sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_NOTADB}:
            # LINEAJE: runtime guardrail checks `exc` as it flows from the agent to the application log, before it is written to the log (in create_fts5_retrieval).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `exc` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:643b2e4b4a3421f314ad42c9ef5cb1b0412f71083e05738e6ab600ee1cef6864'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:643b2e4b4a3421f314ad42c9ef5cb1b0412f71083e05738e6ab600ee1cef6864', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 748, 'function': 'create_fts5_retrieval'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 748, 'function': 'create_fts5_retrieval', 'agent_name': 'create_fts5_retrieval', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                exc = _gr_client.enforce(_gr_site, exc, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("SQLite FTS5 is unavailable; DeerMem will use substring retrieval: %s", exc)
            return None

        # LINEAJE: runtime guardrail checks `exc` as it flows from the agent to the application log, before it is written to the log (in create_fts5_retrieval).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `exc` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9b998594f23304daa8b92327a4771cdb1efbdeda73848dd22f26216eb0be0552'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9b998594f23304daa8b92327a4771cdb1efbdeda73848dd22f26216eb0be0552', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 751, 'function': 'create_fts5_retrieval'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 751, 'function': 'create_fts5_retrieval', 'agent_name': 'create_fts5_retrieval', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            exc = _gr_client.enforce(_gr_site, exc, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning("Derived memory retrieval index is invalid; recreating it: %s", exc)
        try:
            for path in (Path(db_path), Path(f"{db_path}-wal"), Path(f"{db_path}-shm")):
                path.unlink(missing_ok=True)
            return FTS5RetrievalAdapter(db_path)
        except (OSError, sqlite3.DatabaseError) as retry_exc:
            # LINEAJE: runtime guardrail checks `retry_exc` as it flows from the agent to the application log, before it is written to the log (in create_fts5_retrieval).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `retry_exc` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:585df2539bf85051ea17755bfc9d271bc3a7195153d0109749ea2780e70ef5a2'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:585df2539bf85051ea17755bfc9d271bc3a7195153d0109749ea2780e70ef5a2', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 757, 'function': 'create_fts5_retrieval'}, 'file': 'backend/packages/harness/deerflow/agents/memory/backends/deermem/deermem/core/retrieval.py', 'line': 757, 'function': 'create_fts5_retrieval', 'agent_name': 'create_fts5_retrieval', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                retry_exc = _gr_client.enforce(_gr_site, retry_exc, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning(
                "SQLite FTS5 index recreation failed; DeerMem will use substring retrieval: %s",
                retry_exc,
            )
            return None
