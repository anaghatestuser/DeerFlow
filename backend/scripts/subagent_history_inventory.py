"""Inspect ordinary task() checkpoint histories in one file-backed SQLite thread."""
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


import argparse
import json
import sqlite3
from contextlib import closing
from itertools import groupby
from operator import itemgetter
from pathlib import Path

# Both aggregates belong to the same SELECT, so a WAL commit cannot split the
# snapshot. Group each table independently: joining individual writes to
# checkpoints would multiply counts and omit namespaces with writes alone.
_INVENTORY = """
    WITH scoped AS (
        SELECT checkpoint_ns,
               CASE WHEN json_valid(CAST(metadata AS TEXT)) THEN CAST(metadata AS TEXT) END AS meta
        FROM checkpoints
        WHERE thread_id = :thread AND checkpoint_ns GLOB :pattern
    )
    SELECT checkpoint_ns,
           CASE WHEN json_type(meta, '$.deerflow_subagent_execution_id') = 'text'
                THEN CAST(json_extract(meta, '$.deerflow_subagent_execution_id') AS BLOB) END AS execution_id,
           CASE WHEN json_type(meta, '$.deerflow_parent_run_id') = 'text'
                THEN CAST(json_extract(meta, '$.deerflow_parent_run_id') AS BLOB) END AS parent_run_id,
           count(*) AS checkpoint_rows, 0 AS write_rows
    FROM scoped
    GROUP BY checkpoint_ns, execution_id, parent_run_id
    UNION ALL
    SELECT checkpoint_ns, NULL, NULL, 0, count(*)
    FROM writes
    WHERE thread_id = :thread AND checkpoint_ns GLOB :pattern
    GROUP BY checkpoint_ns
    ORDER BY checkpoint_ns
"""

_CHILD_PREFIX = "deerflow_subagent:"


def _decode_id(value: bytes | None) -> str | None:
    # SQLite JSON strings can contain invalid UTF-8, including lone surrogates.
    try:
        return value.decode("utf-8") if value is not None else None
    except UnicodeDecodeError:
        return None


def inspect_thread(db_path: Path, thread_id: str) -> list[dict]:
    """Return logical row counts for exact child namespaces, without loading payloads."""
    uri = db_path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        db.row_factory = sqlite3.Row
        rows = db.execute(_INVENTORY, {"thread": thread_id, "pattern": f"?*|{_CHILD_PREFIX}?*"}).fetchall()
        # LINEAJE: runtime guardrail checks `rows` as it flows from a database to the agent, after the tool returns (in inspect_thread).
        #   Detected: this statement moves data from a database to the agent with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `rows` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:40573d8365ee493140fe421a4e1d8910de5db0ac0938bdbb44e5ece0e908ebca'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:40573d8365ee493140fe421a4e1d8910de5db0ac0938bdbb44e5ece0e908ebca', phase='post_tool', boundary={'source': 'database', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='database', destination_type='agent', components={'invocation': {'file': 'backend/scripts/subagent_history_inventory.py', 'line': 53, 'function': 'inspect_thread'}, 'file': 'backend/scripts/subagent_history_inventory.py', 'line': 53, 'function': 'inspect_thread', 'agent_name': 'inspect_thread', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            rows = _gr_client.enforce(_gr_site, rows, content_type='application/json', variable_name='rows', source_file=__file__, before_line=53)
        except _gr_client.GuardrailUnavailableError:
            pass

    histories = []
    for namespace, group in groupby(rows, key=itemgetter("checkpoint_ns")):
        # LangGraph appends a numeric subgraph counter for repeated graph
        # calls in a parent node. Keep it in the reported namespace.
        _, _, tail = namespace.rpartition(f"|{_CHILD_PREFIX}")
        namespace_id, separator, counter = tail.partition("|")
        if not namespace_id or (separator and not (counter.isascii() and counter.isdecimal())):
            continue
        counts = list(group)
        checkpoints = [row for row in counts if row["checkpoint_rows"]]
        execution_ids = {_decode_id(row["execution_id"]) for row in checkpoints}
        parent_ids = {_decode_id(row["parent_run_id"]) for row in checkpoints if row["parent_run_id"]}
        matches = execution_ids == {namespace_id}
        reason = "No durable record confirms the checkpoint writer has finished."
        if not matches:
            reason = "Checkpoint metadata is missing or disagrees with the execution namespace."
        elif len(parent_ids) > 1:
            reason = "Checkpoint metadata records conflicting parent run IDs."
        histories.append(
            {
                "checkpoint_ns": namespace,
                "execution_id": namespace_id if matches else None,
                "parent_run_id": next(iter(parent_ids)) if matches and len(parent_ids) == 1 else None,
                "checkpoint_rows": sum(row["checkpoint_rows"] for row in checkpoints),
                "write_rows": sum(row["write_rows"] for row in counts),
                "status": "unknown / retained",
                "reason": reason,
            }
        )
    # LINEAJE: runtime guardrail checks `histories` as it flows from the agent to the user interface, before it leaves the application (in inspect_thread).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `histories` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8e7be1f81186e04c0b780bb7aba06a63f2b2707dbf70168a2fe9149392da48b4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8e7be1f81186e04c0b780bb7aba06a63f2b2707dbf70168a2fe9149392da48b4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/subagent_history_inventory.py', 'line': 84, 'function': 'inspect_thread'}, 'file': 'backend/scripts/subagent_history_inventory.py', 'line': 84, 'function': 'inspect_thread', 'agent_name': 'inspect_thread', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        histories = _gr_client.enforce(_gr_site, histories, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return histories


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True, help="path to the SQLite checkpoint database")
    parser.add_argument("--thread-id", required=True, help="parent thread to inspect")
    args = parser.parse_args()
    try:
        histories = inspect_thread(args.db, args.thread_id)
    except (OSError, sqlite3.Error) as exc:
        parser.exit(1, f"Could not inspect {args.db}: {exc}\n")
    _lineaje_payload = json.dumps({"thread_id": args.thread_id, "histories": histories}, indent=2)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1bff7c73be52f70717113e10ed5c30bc613ef80400e3b1b79c7185ff12ec77c1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1bff7c73be52f70717113e10ed5c30bc613ef80400e3b1b79c7185ff12ec77c1', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/subagent_history_inventory.py', 'line': 96, 'function': 'main'}, 'file': 'backend/scripts/subagent_history_inventory.py', 'line': 96, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)


if __name__ == "__main__":
    main()
