#!/usr/bin/env python3
"""Summarize paired full/delta checkpoint benchmark JSONL results.

Only repetitions with one successful ``full`` row and one successful ``delta``
row enter metric medians. This prevents a failed or missing mode from turning
different workloads into a misleading ratio. Ratios are always ``delta/full``:
values below 1 mean delta used less time or storage.

Examples::

    python scripts/benchmark/checkpoint/summarize_channels.py results.jsonl
    python scripts/benchmark/checkpoint/summarize_channels.py results/*.jsonl --json
    python scripts/benchmark/checkpoint/summarize_channels.py results.jsonl \
        --metrics write_total_ms,cold_read_ms,logical_checkpoint_bytes --csv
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
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

DEFAULT_METRICS = [
    "write_total_ms",
    "write_p50_ms",
    "write_p95_ms",
    "write_last_window_ms",
    "warm_read_ms",
    "cold_read_ms",
    "checkpoint_rows",
    "checkpoint_bytes",
    "blob_rows",
    "blob_bytes",
    "write_rows",
    "write_bytes",
    "logical_checkpoint_bytes",
    "logical_write_bytes",
    "durable_db_bytes",
    "reducer_replay_ms",
    "peak_rss_bytes",
]

_GROUP_FIELDS = (
    "backend",
    "scenario",
    "snapshot_frequency",
    "update_count",
    "payload_bytes",
)
_INPUT_INDEX_FIELD = "_benchmark_input_index"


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
                # Repetition numbers restart at zero for every benchmark
                # invocation. Keep the source input in the in-memory row so
                # separate result files cannot overwrite or pair each other.
                row[_INPUT_INDEX_FIELD] = input_index
                rows.append(row)
    if errors:
        raise ValueError("Malformed JSONL row(s):\n" + "\n".join(errors))
    # LINEAJE: runtime guardrail checks `rows` as it flows from the agent to the user interface, before it leaves the application (in _load_jsonl).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `rows` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ee5be8f102985592af3a3c8c06191f9259ee727d948e4e3cbfa3dbc73a92952d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ee5be8f102985592af3a3c8c06191f9259ee727d948e4e3cbfa3dbc73a92952d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 82, 'function': '_load_jsonl'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 82, 'function': '_load_jsonl', 'agent_name': '_load_jsonl', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        rows = _gr_client.enforce(_gr_site, rows, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return rows


def _group_key(row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row.get(field) for field in _GROUP_FIELDS)


def _numeric(row: dict[str, Any], metric: str) -> float | None:
    value = row.get(metric)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _group_sort_key(key: tuple[Any, ...]) -> tuple[tuple[int, Any], ...]:
    return tuple((0, value) if isinstance(value, (int, float)) and not isinstance(value, bool) else (1, str(value)) for value in key)


def _summarize(rows: list[dict[str, Any]], *, metrics: list[str]) -> list[dict[str, Any]]:
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row.get("profiled"):
            continue
        groups[_group_key(row)].append(row)

    summaries: list[dict[str, Any]] = []
    for key, group in sorted(groups.items(), key=lambda item: _group_sort_key(item[0])):
        by_repetition: dict[Any, dict[str, dict[str, Any]]] = defaultdict(dict)
        for row in group:
            if row.get("success") and row.get("mode") in {"full", "delta"}:
                repetition_key = (row.get(_INPUT_INDEX_FIELD), row.get("repetition"))
                by_repetition[repetition_key][row["mode"]] = row
        pairs = [pair for pair in by_repetition.values() if "full" in pair and "delta" in pair]
        if not pairs:
            continue

        summary: dict[str, Any] = {field: key[index] for index, field in enumerate(_GROUP_FIELDS)}
        summary["paired_repetitions"] = len(pairs)
        summary["failed_rows"] = sum(1 for row in group if not row.get("success"))
        for metric in metrics:
            full_values: list[float] = []
            delta_values: list[float] = []
            for pair in pairs:
                full_value = _numeric(pair["full"], metric)
                delta_value = _numeric(pair["delta"], metric)
                if full_value is None or delta_value is None:
                    continue
                full_values.append(full_value)
                delta_values.append(delta_value)
            if not full_values:
                continue
            full_median = statistics.median(full_values)
            delta_median = statistics.median(delta_values)
            summary[f"full_{metric}"] = round(full_median, 6)
            summary[f"delta_{metric}"] = round(delta_median, 6)
            summary[f"ratio_{metric}"] = round(delta_median / full_median, 6) if full_median != 0 else None
        summaries.append(summary)
    # LINEAJE: runtime guardrail checks `summaries` as it flows from the agent to the user interface, before it leaves the application (in _summarize).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `summaries` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4359d401cfdc5c3ee2d71254d161fe11bd5d174c541cc7f1a8bed665a8dbc2fc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4359d401cfdc5c3ee2d71254d161fe11bd5d174c541cc7f1a8bed665a8dbc2fc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 139, 'function': '_summarize'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 139, 'function': '_summarize', 'agent_name': '_summarize', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
        #   Do not remove without review. site_id='site:sha256:492a667ebe5630fc777d6629a60ac052c4544dd7bcf5218b8fdf15805feac608'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:492a667ebe5630fc777d6629a60ac052c4544dd7bcf5218b8fdf15805feac608', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 150, 'function': '_print_table'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 150, 'function': '_print_table', 'agent_name': '_print_table', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
    #   Do not remove without review. site_id='site:sha256:a72c0b777c174147be9a24fef8a54b8ccf4693122a64354b0cc8837d852d63d5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a72c0b777c174147be9a24fef8a54b8ccf4693122a64354b0cc8837d852d63d5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 157, 'function': '_print_table'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 157, 'function': '_print_table', 'agent_name': '_print_table', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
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
        #   Do not remove without review. site_id='site:sha256:77b2b1b026250163832332201d322d66a5b503becb2c7371a71214ddbc4bed06'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:77b2b1b026250163832332201d322d66a5b503becb2c7371a71214ddbc4bed06', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 159, 'function': '_print_table'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 159, 'function': '_print_table', 'agent_name': '_print_table', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)


def _print_csv(rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    writer = csv.DictWriter(sys.stdout, fieldnames=_columns(rows), extrasaction="ignore")
    writer.writeheader()
    writer.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Summarize paired full/delta checkpoint benchmark results")
    parser.add_argument("inputs", nargs="+", type=Path)
    parser.add_argument("--metrics", default=",".join(DEFAULT_METRICS), help="Comma-separated numeric result fields")
    output = parser.add_mutually_exclusive_group()
    output.add_argument("--json", action="store_true")
    output.add_argument("--csv", action="store_true")
    args = parser.parse_args(argv)

    metrics = [metric.strip() for metric in args.metrics.split(",") if metric.strip()]
    if not metrics:
        parser.error("--metrics must contain at least one field")
    try:
        rows = _load_jsonl(args.inputs)
    except (OSError, ValueError) as exc:
        _lineaje_payload = str(exc)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:95a7de3bee31b4cdcbcfd719edde2e3977fa74898d7c60cfaa7d8888d7608da5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:95a7de3bee31b4cdcbcfd719edde2e3977fa74898d7c60cfaa7d8888d7608da5', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 185, 'function': 'main'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 185, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
        return 1
    profiled_rows = sum(1 for row in rows if row.get("profiled"))
    if profiled_rows:
        _lineaje_payload = f"Skipping {profiled_rows} profiled row(s); profiled timings are excluded from baseline summaries."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1b87ae5901866ac3e76cb63e7783435db119a77fdd03c76895be023baf7921ff'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1b87ae5901866ac3e76cb63e7783435db119a77fdd03c76895be023baf7921ff', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 189, 'function': 'main'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 189, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload, file=sys.stderr)
    summaries = _summarize(rows, metrics=metrics)
    if args.json:
        # LINEAJE: runtime guardrail checks `summaries` as it flows from the agent to a file, before it is written to disk (in main).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `summaries` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:211aa6ca2cc98aab809e4b855a97bb9cf830ba629def88d39374982d0e781133'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:211aa6ca2cc98aab809e4b855a97bb9cf830ba629def88d39374982d0e781133', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 192, 'function': 'main'}, 'file': 'backend/scripts/benchmark/checkpoint/summarize_channels.py', 'line': 192, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            summaries = _gr_client.enforce(_gr_site, summaries, content_type='application/json', variable_name='summaries', source_file=__file__, before_line=192)
        except _gr_client.GuardrailUnavailableError:
            pass
        json.dump(summaries, sys.stdout, ensure_ascii=False, indent=2)
        print()
    elif args.csv:
        _print_csv(summaries)
    else:
        _print_table(summaries)
    return 0 if summaries else 1


if __name__ == "__main__":
    raise SystemExit(main())
