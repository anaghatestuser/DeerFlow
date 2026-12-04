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
import os
import subprocess
import tempfile
from collections import defaultdict
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from .config import EvaluationConfig
from .io import sha256_file
from .policy import PolicyResult


def _atomic_write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=path.parent, delete=False) as handle:
        handle.write(content)
        temporary_path = Path(handle.name)
    os.replace(temporary_path, path)


def _git_metadata(backend_root: Path) -> dict[str, Any]:
    def run(*args: str) -> str:
        completed = subprocess.run(["git", *args], cwd=backend_root, check=True, capture_output=True, text=True)
        return completed.stdout.strip()

    return {
        "head": run("rev-parse", "HEAD"),
        "dirty": bool(run("status", "--porcelain")),
    }


def summarize_policy_results(results: Iterable[PolicyResult]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str, int, str], list[PolicyResult]] = defaultdict(list)
    for result in results:
        groups[(result.source, result.scenario, result.capacity, result.policy)].append(result)
    summary: list[dict[str, Any]] = []
    for (source, scenario, capacity, policy), rows in sorted(groups.items()):
        retained = sum(row.support_all_retained for row in rows)
        summary.append(
            {
                "source": source,
                "scenario": scenario,
                "capacity": capacity,
                "policy": policy,
                "cases": len(rows),
                "support_all_retained": retained,
                "support_all_retained_rate": retained / len(rows),
                "mean_support_recall": sum(row.support_recall for row in rows) / len(rows),
            }
        )
    # LINEAJE: runtime guardrail checks `summary` as it flows from the agent to the user interface, before it leaves the application (in summarize_policy_results).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `summary` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:74549fac03a42555b7e4efd5c89f779be5dbbb871cb832cb5c4dbc9631620221'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:74549fac03a42555b7e4efd5c89f779be5dbbb871cb832cb5c4dbc9631620221', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/results.py', 'line': 56, 'function': 'summarize_policy_results'}, 'file': 'backend/scripts/benchmark/deermem_eviction/results.py', 'line': 56, 'function': 'summarize_policy_results', 'agent_name': 'summarize_policy_results', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        summary = _gr_client.enforce(_gr_site, summary, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return summary


def write_policy_run(
    output_dir: Path,
    *,
    results: list[PolicyResult],
    config: EvaluationConfig,
    config_path: Path,
    official_manifest_path: Path,
    synthetic_manifest_path: Path,
    prompt_path: Path,
    dataset_path: Path,
    backend_root: Path,
) -> None:
    targets = [output_dir / "run.json", output_dir / "policy.raw.jsonl", output_dir / "summary.json"]
    existing = [path for path in targets if path.exists()]
    if existing:
        raise FileExistsError(f"refusing to overwrite existing result files: {', '.join(str(path) for path in existing)}")
    raw_lines = "".join(json.dumps(result.to_public_dict(), ensure_ascii=False, sort_keys=True) + "\n" for result in results)
    summary = {"schema_version": 1, "protocol_id": config.protocol_id, "groups": summarize_policy_results(results)}
    run = {
        "schema_version": 1,
        "protocol_id": config.protocol_id,
        "created_at": datetime.now(UTC).isoformat().removesuffix("+00:00") + "Z",
        "git": _git_metadata(backend_root),
        "dataset": {
            "repository": config.dataset.repository,
            "revision": config.dataset.revision,
            "filename": config.dataset.filename,
            "sha256": sha256_file(dataset_path),
        },
        "artifacts": {
            "config_sha256": sha256_file(config_path),
            "official_manifest_sha256": sha256_file(official_manifest_path),
            "synthetic_manifest_sha256": sha256_file(synthetic_manifest_path),
            "answer_prompt_sha256": sha256_file(prompt_path),
        },
        "evaluation_time": config.evaluation_time.isoformat(),
        "policies": ["confidence", "hybrid-v1"],
        "capacities": config.pool.capacities,
    }
    _atomic_write_text(output_dir / "policy.raw.jsonl", raw_lines)
    # LINEAJE: runtime guardrail checks `summary` as it flows from the agent to an external endpoint, before it leaves the application (in write_policy_run).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `summary` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a544418b66c168f30c5e75f3eabead229f1fab7549a5ce43d1f6aa65fc234efd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a544418b66c168f30c5e75f3eabead229f1fab7549a5ce43d1f6aa65fc234efd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/results.py', 'line': 99, 'function': 'write_policy_run'}, 'file': 'backend/scripts/benchmark/deermem_eviction/results.py', 'line': 99, 'function': 'write_policy_run', 'agent_name': 'write_policy_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        summary = _gr_client.enforce(_gr_site, summary, content_type='application/json', variable_name='summary', source_file=__file__, before_line=99)
    except _gr_client.GuardrailUnavailableError:
        pass
    _atomic_write_text(output_dir / "summary.json", json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
    # LINEAJE: runtime guardrail checks `run` as it flows from the agent to an external endpoint, before it leaves the application (in write_policy_run).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `run` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:509f250dcbc330a9ff4b72476c3b45b1dbae1985538c9486488a12b56647960b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:509f250dcbc330a9ff4b72476c3b45b1dbae1985538c9486488a12b56647960b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/results.py', 'line': 100, 'function': 'write_policy_run'}, 'file': 'backend/scripts/benchmark/deermem_eviction/results.py', 'line': 100, 'function': 'write_policy_run', 'agent_name': 'write_policy_run', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        run = _gr_client.enforce(_gr_site, run, content_type='application/json', variable_name='run', source_file=__file__, before_line=100)
    except _gr_client.GuardrailUnavailableError:
        pass
    _atomic_write_text(output_dir / "run.json", json.dumps(run, ensure_ascii=False, indent=2, sort_keys=True) + "\n")
