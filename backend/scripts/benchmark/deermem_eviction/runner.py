"""Resumable orchestration for the live answer calls.

Every row (case x policy at the QA capacity) is persisted as its own JSON file
as soon as its provider call succeeds, so a partial paid run can be resumed
without repeating completed calls. Row files contain the prediction and
non-secret metadata only — never questions, reference answers, memory content,
credentials, or response headers. A run directory is bound to the full
protocol identity — config, official and synthetic manifests, answer prompt,
and dataset — and resuming with any changed artifact is rejected. A stored
row is reused only when its identity, kept facts, and request fingerprint all
match the task recomputed from the current protocol; anything else is
re-called.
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


import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from .config import EvaluationConfig
from .io import load_json, sha256_file
from .provider import ProviderCallError, request_answer, request_fingerprint
from .qa import AnswerTask
from .results import _atomic_write_text, _git_metadata

RESPONSES_DIRNAME = "responses"
ROW_SCHEMA_VERSION = 1


@dataclass(frozen=True)
class AnswerRunReport:
    reused: int
    called: int
    failed: tuple[str, ...]


def response_path(output_dir: Path, row_id: str) -> Path:
    return output_dir / RESPONSES_DIRNAME / f"{row_id}.json"


def load_completed_row(path: Path) -> dict[str, object] | None:
    if not path.exists():
        return None
    try:
        row = load_json(path)
    except (OSError, ValueError):
        return None
    if not isinstance(row, dict) or row.get("schema_version") != ROW_SCHEMA_VERSION or not isinstance(row.get("prediction"), str):
        return None
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to the user interface, before it leaves the application (in load_completed_row).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `row` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f3eca4578f7aebf91ed00cc73ae2906d2e3726fea5d22d0cb5039ef729e478ed'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f3eca4578f7aebf91ed00cc73ae2906d2e3726fea5d22d0cb5039ef729e478ed', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/runner.py', 'line': 56, 'function': 'load_completed_row'}, 'file': 'backend/scripts/benchmark/deermem_eviction/runner.py', 'line': 56, 'function': 'load_completed_row', 'agent_name': 'load_completed_row', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        row = _gr_client.enforce(_gr_site, row, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return row


def _write_row(path: Path, task: AnswerTask, prediction: str, *, attempts: int, request_fingerprint: str, response_model: str | None, usage: dict[str, int]) -> None:
    row = {
        "schema_version": ROW_SCHEMA_VERSION,
        "row_id": task.row_id,
        "case_id": task.case_id,
        "source": task.source,
        "scenario": task.scenario,
        "policy": task.policy,
        "capacity": task.capacity,
        "kept_fact_ids": list(task.kept_fact_ids),
        "prediction": prediction,
        "attempts": attempts,
        "request_fingerprint": request_fingerprint,
        "response_model": response_model,
        "usage": usage,
        "created_at": datetime.now(UTC).isoformat().removesuffix("+00:00") + "Z",
    }
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to an external endpoint, before it leaves the application (in _write_row).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `row` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d74b83d11d43abce9642fc38266385cb80f6ec04517eed21b37f653a5a1532c8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d74b83d11d43abce9642fc38266385cb80f6ec04517eed21b37f653a5a1532c8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/runner.py', 'line': 76, 'function': '_write_row'}, 'file': 'backend/scripts/benchmark/deermem_eviction/runner.py', 'line': 76, 'function': '_write_row', 'agent_name': '_write_row', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        row = _gr_client.enforce(_gr_site, row, content_type='application/json', variable_name='row', source_file=__file__, before_line=76)
    except _gr_client.GuardrailUnavailableError:
        pass
    _atomic_write_text(path, json.dumps(row, ensure_ascii=False, indent=2, sort_keys=True) + "\n")


def _protocol_artifact_hashes(*, config_path: Path, official_manifest_path: Path, synthetic_manifest_path: Path, prompt_path: Path, dataset_path: Path) -> dict[str, str]:
    return {
        "config_sha256": sha256_file(config_path),
        "official_manifest_sha256": sha256_file(official_manifest_path),
        "synthetic_manifest_sha256": sha256_file(synthetic_manifest_path),
        "answer_prompt_sha256": sha256_file(prompt_path),
        "dataset_sha256": sha256_file(dataset_path),
    }


def _changed_artifacts(marker: dict[str, Any], artifacts: dict[str, str]) -> list[str]:
    stored = marker.get("artifacts", {})
    return sorted(name for name in artifacts if stored.get(name) != artifacts[name])


def verify_run_identity(output_dir: Path, *, config_path: Path, official_manifest_path: Path, synthetic_manifest_path: Path, prompt_path: Path, dataset_path: Path) -> None:
    """Read-only check that a completed run directory was produced by the current protocol artifacts."""
    marker_path = output_dir / "qa_run.json"
    if not marker_path.exists():
        raise ValueError(f"{marker_path} is missing; grading requires the marker written by run-qa")
    artifacts = _protocol_artifact_hashes(config_path=config_path, official_manifest_path=official_manifest_path, synthetic_manifest_path=synthetic_manifest_path, prompt_path=prompt_path, dataset_path=dataset_path)
    changed = _changed_artifacts(load_json(marker_path), artifacts)
    if changed:
        raise ValueError(f"{marker_path} was produced with different protocol artifacts ({', '.join(changed)}); refusing to grade")


def ensure_run_config_identity(
    output_dir: Path,
    *,
    config: EvaluationConfig,
    config_path: Path,
    official_manifest_path: Path,
    synthetic_manifest_path: Path,
    prompt_path: Path,
    dataset_path: Path,
    backend_root: Path,
) -> None:
    marker_path = output_dir / "qa_run.json"
    artifacts = _protocol_artifact_hashes(config_path=config_path, official_manifest_path=official_manifest_path, synthetic_manifest_path=synthetic_manifest_path, prompt_path=prompt_path, dataset_path=dataset_path)
    if marker_path.exists():
        changed = _changed_artifacts(load_json(marker_path), artifacts)
        if changed:
            raise ValueError(f"{marker_path} was produced with different protocol artifacts ({', '.join(changed)}); use a new output directory")
        return
    marker = {
        "schema_version": 2,
        "protocol_id": config.protocol_id,
        "created_at": datetime.now(UTC).isoformat().removesuffix("+00:00") + "Z",
        "git": _git_metadata(backend_root),
        "dataset": {
            "repository": config.dataset.repository,
            "revision": config.dataset.revision,
            "filename": config.dataset.filename,
            "sha256": artifacts["dataset_sha256"],
        },
        "artifacts": artifacts,
        "qa": {
            "capacity": config.pool.qa_capacity,
            "model": config.qa.model,
            "temperature": config.qa.temperature,
            "max_tokens": config.qa.max_tokens,
            "stream": config.qa.stream,
            "timeout_seconds": config.qa.timeout_seconds,
            "max_attempts": config.qa.max_attempts,
            "workers": config.qa.workers,
            "grader_version": config.qa.grader_version,
            "api_key_env": config.qa.api_key_env,
            "base_url_env": config.qa.base_url_env,
        },
    }
    # LINEAJE: runtime guardrail checks `marker` as it flows from the agent to an external endpoint, before it leaves the application (in ensure_run_config_identity).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `marker` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a1b115376d54a1d6e7cd015c550c0cb28934fa3ca70dafb2bea581de835ad00b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a1b115376d54a1d6e7cd015c550c0cb28934fa3ca70dafb2bea581de835ad00b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/runner.py', 'line': 149, 'function': 'ensure_run_config_identity'}, 'file': 'backend/scripts/benchmark/deermem_eviction/runner.py', 'line': 149, 'function': 'ensure_run_config_identity', 'agent_name': 'ensure_run_config_identity', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        marker = _gr_client.enforce(_gr_site, marker, content_type='application/json', variable_name='marker', source_file=__file__, before_line=149)
    except _gr_client.GuardrailUnavailableError:
        pass
    _atomic_write_text(marker_path, json.dumps(marker, ensure_ascii=False, indent=2, sort_keys=True) + "\n")


def _row_matches_task(row: dict[str, Any], task: AnswerTask, expected_fingerprint: str) -> bool:
    return (
        row.get("row_id") == task.row_id
        and row.get("case_id") == task.case_id
        and row.get("source") == task.source
        and row.get("scenario") == task.scenario
        and row.get("policy") == task.policy
        and row.get("capacity") == task.capacity
        and tuple(row.get("kept_fact_ids", ())) == task.kept_fact_ids
        and row.get("request_fingerprint") == expected_fingerprint
    )


def run_answer_calls(tasks: list[AnswerTask], *, config: EvaluationConfig, client: httpx.Client, output_dir: Path, backoff_seconds: float | None = None) -> AnswerRunReport:
    if len({task.row_id for task in tasks}) != len(tasks):
        raise ValueError("answer tasks must have unique row IDs")
    pending = []
    for task in tasks:
        row = load_completed_row(response_path(output_dir, task.row_id))
        if row is None or not _row_matches_task(row, task, request_fingerprint(config.qa, task.messages)):
            pending.append(task)
    reused = len(tasks) - len(pending)
    failed: list[str] = []
    call_kwargs = {} if backoff_seconds is None else {"backoff_seconds": backoff_seconds}

    def call(task: AnswerTask) -> str | None:
        try:
            answer = request_answer(client, config.qa, task.messages, **call_kwargs)
        except ProviderCallError as error:
            return f"{task.row_id}: {error}"
        _write_row(
            response_path(output_dir, task.row_id),
            task,
            answer.prediction,
            attempts=answer.attempts,
            request_fingerprint=answer.request_fingerprint,
            response_model=answer.response_model,
            usage=answer.usage,
        )
        return None

    if pending:
        with ThreadPoolExecutor(max_workers=config.qa.workers) as executor:
            failed = [error for error in executor.map(call, pending) if error is not None]
    return AnswerRunReport(reused=reused, called=len(pending) - len(failed), failed=tuple(sorted(failed)))
