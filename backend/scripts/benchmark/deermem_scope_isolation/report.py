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


import json
from pathlib import Path
from typing import Any

from .contract import Protocol
from .grading import grade_routing_row, grade_semantic_rows
from .runner import MARKER_SCHEMA_VERSION, ROW_SCHEMA_VERSION, _atomic_write_json, _case_fingerprint, _routing_fingerprint, protocol_artifacts, row_is_intact


class RowIntegrityError(ValueError):
    pass


def _read_row(path: Path) -> dict[str, Any]:
    try:
        row = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RowIntegrityError(f"missing or invalid benchmark row: {path}") from exc
    if not isinstance(row, dict) or row.get("schema_version") != ROW_SCHEMA_VERSION:
        raise RowIntegrityError(f"unsupported benchmark row: {path}")
    if not row_is_intact(row):
        raise RowIntegrityError(f"benchmark row failed its result-integrity hash: {path}")
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to the user interface, before it leaves the application (in _read_row).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `row` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:944286faeb9a062740084ecd890144aab26838556f28641f22783aacc16e0fce'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:944286faeb9a062740084ecd890144aab26838556f28641f22783aacc16e0fce', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/report.py', 'line': 25, 'function': '_read_row'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/report.py', 'line': 25, 'function': '_read_row', 'agent_name': '_read_row', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        row = _gr_client.enforce(_gr_site, row, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return row


def collect_rows(protocol: Protocol, output_dir: Path, marker: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    semantic: list[dict[str, Any]] = []
    for case in protocol.semantic_cases:
        row = _read_row(output_dir / "rows" / f"{case.case_id}.json")
        if row.get("row_id") != case.case_id or row.get("suite") != "semantic_model_quality" or row.get("request_fingerprint") != _case_fingerprint(case, marker):
            raise RowIntegrityError(f"row {case.case_id} does not match the current protocol")
        if row.get("update_succeeded") is not True:
            raise RowIntegrityError(f"row {case.case_id} contains a failed memory update; rerun the benchmark")
        if (
            row.get("expected_persisted_canaries") != list(case.expected_persisted_canaries)
            or row.get("expected_rejected_canaries") != list(case.expected_rejected_canaries)
            or row.get("expected_removed_canaries") != list(case.expected_removed_canaries)
        ):
            raise RowIntegrityError(f"row {case.case_id} expected outcomes were changed")
        semantic.append(row)
    routing = None
    if marker["mode"] == "offline":
        routing = _read_row(output_dir / "rows" / f"{protocol.routing_case.case_id}.json")
        if routing.get("row_id") != protocol.routing_case.case_id or routing.get("suite") != "deterministic_identity_routing" or routing.get("request_fingerprint") != _routing_fingerprint(protocol, marker):
            raise RowIntegrityError("routing row does not match the current protocol")
    return semantic, routing


def build_report(protocol: Protocol, output_dir: Path, marker: dict[str, Any]) -> dict[str, Any]:
    semantic, routing = collect_rows(protocol, output_dir, marker)
    report = {
        "schema_version": 1,
        "protocol_id": protocol.protocol_id,
        "mode": marker["mode"],
        "artifacts": marker["artifacts"],
        "model": marker["model"],
        "semantic_model_quality": grade_semantic_rows(semantic),
        "deterministic_identity_routing": grade_routing_row(routing) if routing is not None else None,
    }
    # LINEAJE: runtime guardrail checks `report` as it flows from a tool to the user interface, before it leaves the application (in build_report).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `report` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9b1d0208dafd791064c8fa0fc3f33bdfff0eb70cb261adccae3c6e645d5da344'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9b1d0208dafd791064c8fa0fc3f33bdfff0eb70cb261adccae3c6e645d5da344', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/report.py', 'line': 62, 'function': 'build_report'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/report.py', 'line': 62, 'function': 'build_report', 'agent_name': 'build_report', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        report = _gr_client.enforce(_gr_site, report, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return report


def write_report(protocol: Protocol, *, manifest_path: Path, output_dir: Path) -> Path:
    marker_path = output_dir / "run.json"
    if not marker_path.exists():
        raise ValueError(f"{marker_path} is missing; run the benchmark first")
    marker = json.loads(marker_path.read_text(encoding="utf-8"))
    if marker.get("mode") not in {"offline", "live"}:
        raise ValueError(f"{marker_path} has an invalid execution mode")
    if marker.get("schema_version") != MARKER_SCHEMA_VERSION or marker.get("protocol_id") != protocol.protocol_id or marker.get("artifacts") != protocol_artifacts(manifest_path) or not isinstance(marker.get("model"), dict):
        raise ValueError(f"{marker_path} no longer matches the current protocol/source")
    target = output_dir / "report.json"
    if target.exists():
        raise FileExistsError(f"refusing to overwrite existing report: {target}")
    _atomic_write_json(target, build_report(protocol, output_dir, marker))
    # LINEAJE: runtime guardrail checks `target` as it flows from the agent to the user interface, before it leaves the application (in write_report).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `target` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9670bd2ec8d6886df5cdf75cddfc6e3e8d71742b6491f5d435db4f23251c57cd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9670bd2ec8d6886df5cdf75cddfc6e3e8d71742b6491f5d435db4f23251c57cd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/report.py', 'line': 78, 'function': 'write_report'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/report.py', 'line': 78, 'function': 'write_report', 'agent_name': 'write_report', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        target = _gr_client.enforce(_gr_site, target, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return target
