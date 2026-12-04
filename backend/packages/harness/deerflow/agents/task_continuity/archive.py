"""Immutable, checkpoint-reachable source batches in a thread-local SQLite file.

Only visible text and tool-call arguments enter the archive. Message envelopes,
reasoning, artifacts and binary blocks are deliberately not serialized.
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


import asyncio
import hashlib
import json
import logging
import re
import sqlite3
from contextlib import closing
from pathlib import Path

from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.config import get_config

from deerflow.agents.human_input import read_human_input_response
from deerflow.agents.task_continuity.state import normalize_task_history
from deerflow.config.paths import get_paths
from deerflow.runtime.user_context import resolve_runtime_user_id
from deerflow.utils.file_io import run_file_io
from deerflow.utils.messages import message_content_to_text

logger = logging.getLogger(__name__)


def digest(value) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, default=str).encode()).hexdigest()


def scope(runtime) -> tuple[Path, str]:
    context = getattr(runtime, "context", None) or {}
    thread_id = context.get("thread_id")
    if not thread_id:
        config = getattr(runtime, "config", None)
        if config is None:
            try:
                config = get_config()
            except RuntimeError:
                config = {}
        thread_id = config.get("configurable", {}).get("thread_id")
    if not isinstance(thread_id, str) or not thread_id:
        raise ValueError("Task history requires a thread ID")
    user_id = resolve_runtime_user_id(runtime)
    path = get_paths().thread_dir(thread_id, user_id=user_id) / "task-history" / "history.sqlite"
    return path, digest([user_id, thread_id])


def records(messages, cap: int = 16000) -> list[dict]:
    result = []
    for message in messages:
        if not isinstance(message, (HumanMessage, AIMessage, ToolMessage)):
            continue
        # Framework injections are data for the current call, not source history.
        hidden_injection = message.additional_kwargs.get("hide_from_ui") and not (isinstance(message, HumanMessage) and read_human_input_response(message.additional_kwargs) is not None)
        if hidden_injection or any(message.additional_kwargs.get(key) for key in ("deerflow_content_kind", "dynamic_context_reminder")) or (message.name or "").startswith("__"):
            continue
        content = message.content
        # Mixed LangChain content may contain plain strings. Filter typed blocks
        # before normalization so a reasoning/image/unknown block's text field
        # cannot enter the archive through the broader shared text extractor.
        if isinstance(content, list):
            content = [block for block in content if isinstance(block, str) or (isinstance(block, dict) and block.get("type") == "text")]
        text = message_content_to_text(content)
        calls = getattr(message, "tool_calls", None)
        if calls:
            _lineaje_payload = [{k: c.get(k) for k in ("name", "args", "id")} for c in calls]
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in records).
            #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:3d8d24dc49357dc6d8489e15a72faa072dff4ac8e4ee27dfd248093027a14460'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3d8d24dc49357dc6d8489e15a72faa072dff4ac8e4ee27dfd248093027a14460', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 71, 'function': 'records'}, 'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 71, 'function': 'records', 'agent_name': 'records', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=71)
            except _gr_client.GuardrailUnavailableError:
                pass
            text += "\nTool calls: " + json.dumps(_lineaje_payload, ensure_ascii=False, default=str)
        if not text:
            continue
        source = {"role": message.type, "message_id": message.id, "name": message.name, "text": text}
        source_id = "r" + digest(source)[:32]
        result.append({**source, "id": source_id, "text": text[:cap], "truncated": len(text) > cap})
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in records).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ed8f947ef3dc9ebba9d210d42fe1aeb2db902a69cca08516be6ad9349db7e174'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ed8f947ef3dc9ebba9d210d42fe1aeb2db902a69cca08516be6ad9349db7e174', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 77, 'function': 'records'}, 'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 77, 'function': 'records', 'agent_name': 'records', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


def _token_spans(folded: str):
    """Preserve indexed token positions in casefolded text without changing tokenization."""
    for match in re.finditer(r"[^\W_]+", folded):
        word = match.group()
        if re.search(r"[\u3400-\u9fff]", word):
            for index in range(max(1, len(word) - 1)):
                yield word[index : index + 2], match.start() + index, match.start() + min(index + 2, len(word))
        else:
            yield word, match.start(), match.end()


def _tokens(text: str) -> list[str]:
    return list(dict.fromkeys(word for word, _, _ in _token_spans(text.casefold())))


def terms(text: str) -> list[str]:
    return _tokens(text[:500])[:32]


def index_text(text: str) -> str:
    return " ".join(_tokens(text))


def _search_excerpt(text: str, keywords: list[str], *, substring: bool) -> dict:
    """Locate the first fitting casefolded keyword match in the readable source."""
    folded = text.casefold()
    if substring:
        hits = [(position, position + len(term)) for term in keywords if (position := folded.find(term)) >= 0]
    else:
        keyword_set = set(keywords)
        hits = [(left, right) for word, left, right in _token_spans(folded) if word in keyword_set]
    start = 0
    if hits:
        positions = [index for index, char in enumerate(text) for _ in char.casefold()]
        fitting_hits = []
        for left, right in hits:
            term = folded[left:right]
            while left >= 0:
                match_start, match_end = positions[left], positions[right - 1] + 1
                if match_end - match_start <= 600:
                    fitting_hits.append((match_start, match_end))
                    break
                if not substring:
                    break
                # A later occurrence can have a shorter original span even
                # though it casefolds to the same term. Preserve overlaps.
                left = folded.find(term, left + 1)
                right = left + len(term)
        hits = fitting_hits
    if hits:
        match_start, match_end = min(hits)
        start = max(0, min(match_start - (600 - (match_end - match_start)) // 2, len(text) - 600))
    end = min(len(text), start + 600)
    return {"excerpt": text[start:end], "excerpt_start": start, "excerpt_end": end, "excerpt_match": bool(hits)}


def reachable(state: dict, owner: str) -> list[str]:
    history = normalize_task_history(state.get("task_history"))
    if history.get("scope") != owner:
        return []
    return history.get("batches", [])


def capture(state: dict, runtime, messages, config) -> dict:
    """Publish a batch only via the returned checkpoint update; rollback stays isolated."""
    history = normalize_task_history(state.get("task_history"))
    try:
        path, owner = scope(runtime)
        old = reachable(state, owner)
        sources = records(messages, config.max_record_chars)
        omitted = max(0, len(sources) - config.max_records_per_batch)
        sources = sources[-config.max_records_per_batch :]
        batch = digest([owner, sources])
        batches = [*[previous for previous in old if previous != batch], batch][-config.max_batches :]
        placeholders = ",".join("?" for _ in batches)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with closing(sqlite3.connect(path, timeout=5)) as db, db:
            db.execute("PRAGMA max_page_count=32768")  # 128 MiB at SQLite's default page size.
            db.execute("CREATE TABLE IF NOT EXISTS batches (id TEXT PRIMARY KEY, created INTEGER)")
            db.execute("CREATE VIRTUAL TABLE IF NOT EXISTS sources USING fts5(batch UNINDEXED, id UNINDEXED, payload UNINDEXED, words)")
            # Lock before selecting victims, so concurrent captures cannot plan
            # against stale retention state. Rollback restores evicted rows if
            # the replacement still cannot fit within SQLite's page ceiling.
            db.execute("BEGIN IMMEDIATE")
            exists = db.execute("SELECT 1 FROM batches WHERE id=?", (batch,)).fetchone()
            # LINEAJE: runtime guardrail checks `exists` as it flows from a database to the agent, after the tool returns (in capture).
            #   Detected: this statement moves data from a database to the agent with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `exists` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d96da1b802d94427316012afef13f9d54c2248e57feae8981649ef9d0aa74421'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d96da1b802d94427316012afef13f9d54c2248e57feae8981649ef9d0aa74421', phase='post_tool', boundary={'source': 'database', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='database', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 164, 'function': 'capture'}, 'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 164, 'function': 'capture', 'agent_name': 'capture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                exists = _gr_client.enforce(_gr_site, exists, content_type='application/json', variable_name='exists', source_file=__file__, before_line=164)
            except _gr_client.GuardrailUnavailableError:
                pass
            created = db.execute("SELECT COALESCE(MAX(created) + 1, 1) FROM batches").fetchone()[0]
            # Retain the batches referenced by the next checkpoint first. An
            # earlier capture may have finished writing without publishing its checkpoint.
            expired = db.execute(
                f"SELECT id FROM batches WHERE id != ? ORDER BY (id IN ({placeholders})) DESC, created DESC LIMIT -1 OFFSET ?",
                [batch, *batches, config.max_batches - 1],
            ).fetchall()
            # LINEAJE: runtime guardrail checks `expired` as it flows from a database to the agent, after the tool returns (in capture).
            #   Detected: this statement moves data from a database to the agent with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `expired` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:70144ea4b7e0e261ae025aa3350cbfe2ffe0e85cbf12e6368f20363f7d2b79a6'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:70144ea4b7e0e261ae025aa3350cbfe2ffe0e85cbf12e6368f20363f7d2b79a6', phase='post_tool', boundary={'source': 'database', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='database', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 168, 'function': 'capture'}, 'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 168, 'function': 'capture', 'agent_name': 'capture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                expired = _gr_client.enforce(_gr_site, expired, content_type='application/json', variable_name='expired', source_file=__file__, before_line=168)
            except _gr_client.GuardrailUnavailableError:
                pass
            for (expired_id,) in expired:
                db.execute("DELETE FROM sources WHERE batch=?", (expired_id,))
                db.execute("DELETE FROM batches WHERE id=?", (expired_id,))
            if not exists:
                db.execute("INSERT INTO batches VALUES (?, ?)", (batch, created))
                db.executemany("INSERT INTO sources VALUES (?, ?, ?, ?)", [(batch, r["id"], json.dumps(r, ensure_ascii=False), index_text(r["text"])) for r in sources])
        return {"scope": owner, "batches": batches, "omitted_records": omitted, "status": "available"}
    except (OSError, sqlite3.Error, ValueError):
        _lineaje_payload = "Task history capture unavailable; preserving ordinary compaction"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in capture).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:875a51ee815d29a17661161927f17a978943228759255fdd00f8bcdfd7edffde'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:875a51ee815d29a17661161927f17a978943228759255fdd00f8bcdfd7edffde', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 180, 'function': 'capture'}, 'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 180, 'function': 'capture', 'agent_name': 'capture', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        logger.warning(_lineaje_payload, exc_info=False)
        return {**history, "status": "unavailable"}


async def acapture(*args) -> dict:
    # Drain a started filesystem write before cancellation can release thread resources.
    task = asyncio.create_task(run_file_io(capture, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                continue
        raise


def lookup(state: dict, runtime, *, query: str | None = None, source_id: str | None = None, role: str | None = None, excerpts: bool = False, latest_first: bool = False) -> dict:
    path, owner = scope(runtime)
    batches = reachable(state, owner)
    active = records(state.get("messages", []), 64000)
    keywords = terms(query or "")
    if query is not None and not keywords:
        return {"results": [], "status": "empty_query"}
    found = {}
    history = normalize_task_history(state.get("task_history"))
    status = "unavailable" if history.get("status") == "unavailable" else "available"
    active_matches = []
    for row in active:
        if (source_id and row["id"] == source_id) or (query is not None and (role is None or row["role"] == role) and any(t in row["text"].casefold() for t in keywords)):
            active_matches.append(row)
    latest_active = {row["id"]: row for row in reversed(active_matches)} if latest_first else {}
    archive_limit = max(0, 8 - len(latest_active))
    if batches:
        try:
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
                placeholders = ",".join("?" for _ in batches)
                present = db.execute(f"SELECT count(*) FROM batches WHERE id IN ({placeholders})", batches).fetchone()[0]
                if present != len(batches) and status != "unavailable":
                    status = "partially_expired"
                rows = ()
                if source_id:
                    rows = db.execute(f"SELECT payload FROM sources WHERE batch IN ({placeholders}) AND id=? ORDER BY rowid LIMIT 1", [*batches, source_id])
                    # LINEAJE: runtime guardrail checks `rows` as it flows from a database to the agent, after the tool returns (in lookup).
                    #   Detected: this statement moves data from a database to the agent with no runtime policy check (detection confidence: medium).
                    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `rows` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:83c60267ae93120ba105b95b7ff3e2e3193e34d53d2e7e6d9ecc5e5f72590f93'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:83c60267ae93120ba105b95b7ff3e2e3193e34d53d2e7e6d9ecc5e5f72590f93', phase='post_tool', boundary={'source': 'database', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='database', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 223, 'function': 'lookup'}, 'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 223, 'function': 'lookup', 'agent_name': 'lookup', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        rows = _gr_client.enforce(_gr_site, rows, content_type='application/json', variable_name='rows', source_file=__file__, before_line=223)
                    except _gr_client.GuardrailUnavailableError:
                        pass
                elif archive_limit:
                    match = " OR ".join('"' + term.replace('"', '""') + '"' for term in keywords)
                    role_filter = " AND json_extract(payload, '$.role') = ?" if role is not None else ""
                    parameters = [match, *batches, *([role] if role is not None else [])]
                    order_by = "rank"
                    if latest_first:
                        # Recapture moves the checkpoint reference while keeping its stored row IDs.
                        batch_positions = " ".join(f"WHEN ? THEN {position}" for position in range(len(batches)))
                        order_by = f"CASE batch {batch_positions} END DESC, rowid DESC"
                        parameters.extend(batches)
                    # Sort the bounded archive before taking distinct sources.
                    # A SQL row limit can hide distinct sources behind duplicates.
                    rows = db.execute(f"SELECT payload FROM sources WHERE sources MATCH ? AND batch IN ({placeholders}){role_filter} ORDER BY {order_by}", parameters)
                    # LINEAJE: runtime guardrail checks `rows` as it flows from a database to the agent, after the tool returns (in lookup).
                    #   Detected: this statement moves data from a database to the agent with no runtime policy check (detection confidence: medium).
                    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `rows` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
                    #   Do not remove without review. site_id='site:sha256:7a76a3264abc2ecd66c07103fac730f76b79922b3044e239ed92f123357245d9'
                    _gr_client = _lineaje_load_gr_client()
                    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7a76a3264abc2ecd66c07103fac730f76b79922b3044e239ed92f123357245d9', phase='post_tool', boundary={'source': 'database', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='database', destination_type='agent', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 236, 'function': 'lookup'}, 'file': 'backend/packages/harness/deerflow/agents/task_continuity/archive.py', 'line': 236, 'function': 'lookup', 'agent_name': 'lookup', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                    try:
                        rows = _gr_client.enforce(_gr_site, rows, content_type='application/json', variable_name='rows', source_file=__file__, before_line=236)
                    except _gr_client.GuardrailUnavailableError:
                        pass
                for (payload,) in rows:
                    row = json.loads(payload)
                    if row["id"] in latest_active:
                        continue
                    # Repeated archives share one result slot in either order.
                    found.setdefault(row["id"], row)
                    if len(found) == archive_limit:
                        break
                if excerpts and query is not None and found:
                    # A source may be archived at different lengths; select its first stored version, as history_read does.
                    ids = list(found)
                    id_placeholders = ",".join("?" for _ in ids)
                    canonical = {}
                    for (payload,) in db.execute(f"SELECT payload FROM sources WHERE batch IN ({placeholders}) AND id IN ({id_placeholders}) ORDER BY rowid", [*batches, *ids]):
                        row = json.loads(payload)
                        canonical.setdefault(row["id"], row)
                    found.update(canonical)
        except (OSError, sqlite3.Error):
            status = "unavailable"
    elif history.get("scope") is not None and history["scope"] != owner:
        status = "scope_unavailable"
    archived_matches = list(found.values())
    active_by_id = {row["id"]: row for row in active}
    archived_matches = [active_by_id.get(row["id"], row) for row in archived_matches]
    if latest_first:
        results = [*latest_active.values(), *archived_matches][:8]
    else:
        archived_ids = set(found)
        active_only_by_id = {}
        for row in active_matches:
            if row["id"] not in archived_ids:
                active_only_by_id.setdefault(row["id"], row)
        active_only = list(active_only_by_id.values())
        results = archived_matches[: max(0, 8 - len(active_only))] + active_only[:8]
    if excerpts and query is not None:
        excerpts_result = []
        for row in results:
            # Active text takes precedence when reading by ID, even if only archived FTS matched the source.
            row = dict(active_by_id.get(row["id"], row))
            row.update(_search_excerpt(row.pop("text"), keywords, substring=row["id"] in active_by_id))
            excerpts_result.append(row)
        results = excerpts_result
    return {"results": results, "status": status}
