#!/usr/bin/env python3
"""Shared infrastructure for the checkpoint benchmark family.

Pure, stateless helpers plus the child-process controller protocol used by
both bench_channels.py (storage microbenchmark) and bench_production.py
(production-shaped benchmark). Scripts in this folder import this module via
a sibling sys.path insert; it is not a package.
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


import cProfile
import hashlib
import json
import os
import statistics
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

from langchain_core.messages import AnyMessage

try:
    import resource
except ImportError:  # pragma: no cover - Windows only
    resource = None  # type: ignore[assignment]

GIT_SHA_ENV = "DEERFLOW_CHECKPOINT_BENCH_GIT_SHA"


def parse_positive_int_csv(value: str, *, option: str) -> list[int]:
    if not value or value.startswith(",") or value.endswith(",") or ",," in value:
        raise ValueError(f"{option} must be a comma-separated list of positive integers")
    result: list[int] = []
    seen: set[int] = set()
    duplicates: list[int] = []
    try:
        parsed = [int(part.strip()) for part in value.split(",")]
    except ValueError as exc:
        raise ValueError(f"{option} must be a comma-separated list of positive integers") from exc
    if any(item <= 0 for item in parsed):
        raise ValueError(f"{option} values must be positive integers")
    for item in parsed:
        if item not in seen:
            result.append(item)
            seen.add(item)
        elif item not in duplicates:
            duplicates.append(item)
    if duplicates:
        _lineaje_payload = f"{option}: ignored duplicate value(s): {', '.join(str(item) for item in duplicates)}; use --repetitions for repeated samples."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in parse_positive_int_csv).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c660107ed46fd03b83f8c44a8af1028f0e4b17dd38903f68e9e1431dd1fc6236'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c660107ed46fd03b83f8c44a8af1028f0e4b17dd38903f68e9e1431dd1fc6236', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 53, 'function': 'parse_positive_int_csv'}, 'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 53, 'function': 'parse_positive_int_csv', 'agent_name': 'parse_positive_int_csv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(
            _lineaje_payload,
            file=sys.stderr,
        )
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in parse_positive_int_csv).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e5bbf8c400d0c47fe10c900cfc36cdb9d7f887e4e4ca09591bd704f996495be6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e5bbf8c400d0c47fe10c900cfc36cdb9d7f887e4e4ca09591bd704f996495be6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 57, 'function': 'parse_positive_int_csv'}, 'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 57, 'function': 'parse_positive_int_csv', 'agent_name': 'parse_positive_int_csv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


def parse_choice_csv(value: str, *, option: str, choices: tuple[str, ...]) -> list[str]:
    if not value or value.startswith(",") or value.endswith(",") or ",," in value:
        raise ValueError(f"{option} must contain one or more of: {', '.join(choices)}")
    result: list[str] = []
    duplicates: list[str] = []
    for raw in value.split(","):
        item = raw.strip()
        if item not in choices:
            raise ValueError(f"{option} contains unsupported value {item!r}; expected: {', '.join(choices)}")
        if item not in result:
            result.append(item)
        elif item not in duplicates:
            duplicates.append(item)
    if duplicates:
        _lineaje_payload = f"{option}: ignored duplicate value(s): {', '.join(duplicates)}; use --repetitions for repeated samples."
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in parse_choice_csv).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c61f6bb4236a6cec00ac51589ddf3022a82334f1ca3ad3e1aecae122b2d98641'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c61f6bb4236a6cec00ac51589ddf3022a82334f1ca3ad3e1aecae122b2d98641', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 74, 'function': 'parse_choice_csv'}, 'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 74, 'function': 'parse_choice_csv', 'agent_name': 'parse_choice_csv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(
            _lineaje_payload,
            file=sys.stderr,
        )
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in parse_choice_csv).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9914e0c3199ca8b213b18b7350befd78b9c310633a77ae62b0516ed7817b21bc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9914e0c3199ca8b213b18b7350befd78b9c310633a77ae62b0516ed7817b21bc', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 78, 'function': 'parse_choice_csv'}, 'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 78, 'function': 'parse_choice_csv', 'agent_name': 'parse_choice_csv', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


def canonical_messages_digest(messages: list[AnyMessage]) -> str:
    canonical = [
        {
            "id": message.id,
            "type": message.type,
            "content": message.content,
        }
        for message in messages
    ]
    # LINEAJE: runtime guardrail checks `canonical` as it flows from the agent to an external endpoint, before it leaves the application (in canonical_messages_digest).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `canonical` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a529ccd22b2ea9dfe8494a10414eab3acbf93072fb45a0d26bf26e67d2029de0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a529ccd22b2ea9dfe8494a10414eab3acbf93072fb45a0d26bf26e67d2029de0', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 90, 'function': 'canonical_messages_digest'}, 'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 90, 'function': 'canonical_messages_digest', 'agent_name': 'canonical_messages_digest', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        canonical = _gr_client.enforce(_gr_site, canonical, content_type='application/json', variable_name='canonical', source_file=__file__, before_line=90)
    except _gr_client.GuardrailUnavailableError:
        pass
    payload = json.dumps(canonical, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * percentile / 100
    lower = int(rank)
    upper = min(lower + 1, len(ordered) - 1)
    fraction = rank - lower
    return ordered[lower] * (1 - fraction) + ordered[upper] * fraction


def window_median(values: list[float], window: Literal["first", "middle", "last"]) -> float:
    if not values:
        return 0.0
    width = max(1, len(values) // 10)
    if window == "first":
        selected = values[:width]
    elif window == "last":
        selected = values[-width:]
    else:
        center = len(values) // 2
        start = max(0, center - width // 2)
        selected = values[start : start + width]
    return statistics.median(selected)


def resolve_git_sha() -> str:
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"],
            # scripts/benchmark/checkpoint/checkpoint_bench_common.py -> repo root
            cwd=Path(__file__).resolve().parents[4],
            check=True,
            capture_output=True,
            text=True,
            timeout=5,
        ).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def safe_error(error: BaseException | str, *, work_dir: Path | None = None) -> str:
    message = str(error).replace(str(Path.home()), "<home>")
    if work_dir is not None:
        message = message.replace(str(work_dir), "<work-dir>")
    return message[:2000]


def file_size(path: Path) -> int:
    try:
        return path.stat().st_size
    except FileNotFoundError:
        return 0


def peak_rss_bytes() -> int | None:
    if resource is None:
        return None
    peak_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(peak_rss) if sys.platform == "darwin" else int(peak_rss * 1024)


def run_profiled(fn: Callable[..., dict[str, Any]], *args: Any, profile_path: Path, **kwargs: Any) -> dict[str, Any]:
    """Run *fn* under cProfile, mark the row, and dump stats."""
    profile_path.parent.mkdir(parents=True, exist_ok=True)
    profiler = cProfile.Profile()
    row = profiler.runcall(fn, *args, **kwargs)
    row["profiled"] = True
    profiler.dump_stats(profile_path)
    # LINEAJE: runtime guardrail checks `row` as it flows from a tool to the user interface, before it leaves the application (in run_profiled).
    #   Detected: this statement moves data from a tool to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012, AI_DAT_SEC_027; sensitive values in `row` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ead991a683c197887b04112a96e438eda1637beaeb4434229bd9f3346a010b0b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ead991a683c197887b04112a96e438eda1637beaeb4434229bd9f3346a010b0b', phase='data_egress', boundary={'source': 'tool_result', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='tool', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 165, 'function': 'run_profiled'}, 'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 165, 'function': 'run_profiled', 'agent_name': 'run_profiled', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        row = _gr_client.enforce(_gr_site, row, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return row


def run_child_case(
    *,
    script: Path,
    worker_args: list[str],
    failure_row: Callable[[str], dict[str, Any]],
    timeout_seconds: float,
    git_sha: str,
) -> dict[str, Any]:
    """Run one benchmark case in a fresh child process; return its JSONL row.

    The child prints exactly one JSON row on its last stdout line. Any
    protocol failure is converted into a failure row via *failure_row*.
    """
    command = [sys.executable, str(script), *worker_args]
    started = time.perf_counter()
    child_env = os.environ.copy()
    child_env[GIT_SHA_ENV] = git_sha
    try:
        completed = subprocess.run(
            command,
            check=False,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
            env=child_env,
        )
    except subprocess.TimeoutExpired:
        return failure_row(f"child process timed out after {timeout_seconds:g} seconds")
    child_process_ms = (time.perf_counter() - started) * 1000
    output_lines = [line for line in completed.stdout.splitlines() if line.strip()]
    if not output_lines:
        return failure_row(f"child process returned {completed.returncode} without a result")
    try:
        row = json.loads(output_lines[-1])
    except json.JSONDecodeError:
        return failure_row(f"child process returned {completed.returncode} with malformed JSON")
    row["child_process_ms"] = child_process_ms
    if completed.returncode != 0 and row.get("success"):
        row["success"] = False
        row["error"] = f"child process exited with status {completed.returncode}"
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to the user interface, before it leaves the application (in run_child_case).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `row` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ef75e7c2d10dd8265a9d851f66549c2806ce762b76c0eb29e914a5f65b7affce'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ef75e7c2d10dd8265a9d851f66549c2806ce762b76c0eb29e914a5f65b7affce', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 208, 'function': 'run_child_case'}, 'file': 'backend/scripts/benchmark/checkpoint/checkpoint_bench_common.py', 'line': 208, 'function': 'run_child_case', 'agent_name': 'run_child_case', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        row = _gr_client.enforce(_gr_site, row, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return row
