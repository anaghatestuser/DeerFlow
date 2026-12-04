#!/usr/bin/env python3
"""Summarize paired full/delta production-benchmark JSONL results.

Full rows carry snapshot_frequency=None; each delta frequency group pairs
against the full row at the same (turns, payload_bytes, repetition). Ratios
are always delta/full. Decision metrics: snapshot_write_spike (delta
checkpoint_write p99/p50), cache_effect_ms (state cold - warm p50), and
checkpoint_write_share (checkpoint_write p50 / run_turn p50). Unless
--metrics is given, history_limit_*_cold_ms / history_limit_*_warm_p50_ms
fields found in the input rows are appended to the default metric list.

Example::

    python scripts/benchmark/checkpoint/summarize_production.py results.jsonl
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


import argparse
import csv
import json
import re
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

DEFAULT_METRICS = [
    "run_turn_p50_ms",
    "run_turn_p95_ms",
    "checkpoint_write_p50_ms",
    "checkpoint_write_p95_ms",
    "state_cold_ms",
    "state_warm_p50_ms",
    "state_warm_p95_ms",
    "db_bytes",
    "peak_rss_bytes",
]

_GROUP_FIELDS = ("turns", "payload_bytes", "snapshot_frequency")
_INPUT_INDEX_FIELD = "_benchmark_input_index"
_HISTORY_METRIC_RE = re.compile(r"history_limit_(\d+)_(?:cold_ms|warm_p50_ms)")


def _discover_history_metrics(rows: list[dict[str, Any]]) -> list[str]:
    """Auto-discover per-limit history metrics present in the input rows."""
    discovered = {key for row in rows for key in row if _HISTORY_METRIC_RE.fullmatch(key)}
    return sorted(discovered, key=lambda key: (int(_HISTORY_METRIC_RE.fullmatch(key).group(1)), key))  # type: ignore[union-attr]


def _load_jsonl(paths: list[Path]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    errors: list[str] = []
    for input_index, path in enumerate(paths):
        with path.open("r", encoding="utf-8") as input_file:
            for line_number, raw_line in enumerate(input_file, start=1):
                line = raw_line.strip()
                if not line or line.startswith("#"):
                    continue
                try:
                    row = json.loads(line)
                except json.JSONDecodeError as exc:
                    errors.append(f"{path}:{line_number}: {exc.msg}")
                    continue
                if not isinstance(row, dict):
                    errors.append(f"{path}:{line_number}: expected a JSON object")
                    continue
                row[_INPUT_INDEX_FIELD] = input_index
                rows.append(row)
    if errors:
        raise ValueError("Malformed JSONL row(s):\n" + "\n".join(errors))
    # LINEAJE: runtime guardrail checks `rows` as it flows from the agent to the user interface, before it leaves the application (in _load_jsonl).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rows` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c02e86a615e23848c3e7d416a86778a1115d43414ff6606fd661da6b10c7dd51'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c02e86a615e23848c3e7d416a86778a1115d43414ff6606fd661da6b10c7dd51', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 73, 'function': '_load_jsonl'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 73, 'function': '_load_jsonl', 'agent_name': '_load_jsonl', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        rows = _gr_client.enforce(_gr_site, rows, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return rows


def _numeric(row: dict[str, Any], metric: str) -> float | None:
    value = row.get(metric)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _medians(rows: list[dict[str, Any]], metric: str) -> float | None:
    values = [v for row in rows if (v := _numeric(row, metric)) is not None]
    return statistics.median(values) if values else None


def _summarize(rows: list[dict[str, Any]], *, metrics: list[str]) -> list[dict[str, Any]]:
    # Full rows are frequency-less; index them for broadcast pairing.
    full_rows: dict[tuple, dict[str, Any]] = {}
    delta_groups: dict[tuple, dict[tuple, dict[str, Any]]] = defaultdict(dict)
    failed_rows: list[dict[str, Any]] = []
    for row in rows:
        if row.get("profiled"):
            continue
        if not row.get("success"):
            failed_rows.append(row)
            continue
        rep_key = (row.get(_INPUT_INDEX_FIELD), row.get("repetition"), row.get("turns"), row.get("payload_bytes"))
        if row.get("mode") == "full":
            full_rows[rep_key] = row
        elif row.get("mode") == "delta":
            group_key = tuple(row.get(field) for field in _GROUP_FIELDS)
            delta_groups[group_key][rep_key] = row

    summaries: list[dict[str, Any]] = []
    for group_key in sorted(delta_groups, key=str):
        deltas = delta_groups[group_key]
        pairs = [(full_rows[k], d) for k, d in deltas.items() if k in full_rows]
        if not pairs:
            continue
        summary: dict[str, Any] = {field: group_key[index] for index, field in enumerate(_GROUP_FIELDS)}
        summary["paired_repetitions"] = len(pairs)
        # Per-group failures: a failed delta row counts toward the group whose
        # (turns, payload_bytes, snapshot_frequency) it matches; a failed full
        # row (frequency-less) counts toward every group at the same
        # (turns, payload_bytes).
        summary["failed_rows"] = sum(1 for row in failed_rows if row.get("turns") == group_key[0] and row.get("payload_bytes") == group_key[1] and (row.get("snapshot_frequency") is None or row.get("snapshot_frequency") == group_key[2]))
        full_pair_rows = [pair[0] for pair in pairs]
        delta_pair_rows = [pair[1] for pair in pairs]
        for metric in metrics:
            full_median = _medians(full_pair_rows, metric)
            delta_median = _medians(delta_pair_rows, metric)
            if full_median is None or delta_median is None:
                continue
            summary[f"full_{metric}"] = round(full_median, 6)
            summary[f"delta_{metric}"] = round(delta_median, 6)
            summary[f"ratio_{metric}"] = round(delta_median / full_median, 6) if full_median != 0 else None
        for label, group_rows in (("full", full_pair_rows), ("delta", delta_pair_rows)):
            p50 = _medians(group_rows, "checkpoint_write_p50_ms")
            p99 = _medians(group_rows, "checkpoint_write_p99_ms")
            run_p50 = _medians(group_rows, "run_turn_p50_ms")
            cold = _medians(group_rows, "state_cold_ms")
            warm = _medians(group_rows, "state_warm_p50_ms")
            if p50 and p99 is not None:
                summary[f"{label}_snapshot_write_spike"] = round(p99 / p50, 6)
            if p50 is not None and run_p50:
                summary[f"{label}_checkpoint_write_share"] = round(p50 / run_p50, 6)
            if cold is not None and warm is not None:
                summary[f"{label}_cache_effect_ms"] = round(cold - warm, 6)
        summaries.append(summary)
    # LINEAJE: runtime guardrail checks `summaries` as it flows from the agent to the user interface, before it leaves the application (in _summarize).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `summaries` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ef98046ec37d6203ee1bf9a7a2c15b553fae98d24bad2cb2b18833894d556da5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ef98046ec37d6203ee1bf9a7a2c15b553fae98d24bad2cb2b18833894d556da5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 142, 'function': '_summarize'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 142, 'function': '_summarize', 'agent_name': '_summarize', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        summaries = _gr_client.enforce(_gr_site, summaries, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return summaries


def _columns(rows: list[dict[str, Any]]) -> list[str]:
    preferred = [*_GROUP_FIELDS, "paired_repetitions", "failed_rows"]
    extras = sorted({key for row in rows for key in row if key not in preferred})
    return [field for field in preferred if any(field in row for row in rows)] + extras


def _print_table(rows: list[dict[str, Any]]) -> None:
    if not rows:
        _lineaje_payload = "(no comparable full/delta pairs)"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _print_table).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3581aa5614462e064fa8abc0e93f257e1bf2698210812834ed89b5acdd04c8f4'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3581aa5614462e064fa8abc0e93f257e1bf2698210812834ed89b5acdd04c8f4', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 153, 'function': '_print_table'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 153, 'function': '_print_table', 'agent_name': '_print_table', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        return
    columns = _columns(rows)
    widths = {column: len(column) for column in columns}
    for row in rows:
        for column in columns:
            widths[column] = max(widths[column], len(str(row.get(column, ""))))
    _lineaje_payload = "  ".join(column.rjust(widths[column]) for column in columns)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _print_table).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:30e4cdf7a0081638eb99d518ba6206c700be0e3b54c6cf0728f44e8df93d2111'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:30e4cdf7a0081638eb99d518ba6206c700be0e3b54c6cf0728f44e8df93d2111', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 160, 'function': '_print_table'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 160, 'function': '_print_table', 'agent_name': '_print_table', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    for row in rows:
        _lineaje_payload = "  ".join(str(row.get(column, "")).rjust(widths[column]) for column in columns)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in _print_table).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:6e1798dd3ac42fffb536ef324b75c49e5aceddce6ff1b810794d6a0cf13012ea'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6e1798dd3ac42fffb536ef324b75c49e5aceddce6ff1b810794d6a0cf13012ea', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 162, 'function': '_print_table'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 162, 'function': '_print_table', 'agent_name': '_print_table', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Summarize production-shaped checkpoint benchmark results")
    parser.add_argument("inputs", nargs="+", type=Path)
    parser.add_argument("--metrics", default=None, help="comma-separated metric fields; defaults to the built-in list plus auto-discovered history_limit_* metrics")
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--json", action="store_true")
    output.add_argument("--csv", action="store_true")
    args = parser.parse_args(argv)

    try:
        rows = _load_jsonl(args.inputs)
    except (OSError, ValueError) as exc:
        _lineaje_payload = str(exc)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1a0acca086727012f98927f2e1be7aa2a431e67184a66d3043ae3383f6f2b372'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1a0acca086727012f98927f2e1be7aa2a431e67184a66d3043ae3383f6f2b372', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 177, 'function': 'main'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 177, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
        return 1
    if args.metrics is None:
        metrics = [*DEFAULT_METRICS, *_discover_history_metrics(rows)]
    else:
        metrics = [metric.strip() for metric in args.metrics.split(",") if metric.strip()]
        if not metrics:
            parser.error("--metrics must contain at least one field")
    summaries = _summarize(rows, metrics=metrics)
    if args.json:
        # LINEAJE: runtime guardrail checks `summaries` as it flows from the agent to a file, before it is written to disk (in main).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `summaries` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bcdf4cc6addd59a3d6d2bcbaa7724b7983b57c62323ad91d61306651d98a3c0f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bcdf4cc6addd59a3d6d2bcbaa7724b7983b57c62323ad91d61306651d98a3c0f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 187, 'function': 'main'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_production.py', 'line': 187, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            summaries = _gr_client.enforce(_gr_site, summaries, content_type='application/json', variable_name='summaries', source_file=__file__, before_line=187)
        except _gr_client.GuardrailUnavailableError:
            pass
        json.dump(summaries, sys.stdout, ensure_ascii=False, indent=2)
        print()
    elif args.csv:
        writer = csv.DictWriter(sys.stdout, fieldnames=_columns(summaries), extrasaction="ignore")
        writer.writeheader()
        writer.writerows(summaries)
    else:
        _print_table(summaries)
    return 0 if summaries else 1


if __name__ == "__main__":
    raise SystemExit(main())
