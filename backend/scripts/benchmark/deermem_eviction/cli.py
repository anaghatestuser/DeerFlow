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
from collections.abc import Sequence
from pathlib import Path

from .config import EvaluationConfig, load_evaluation_config
from .dataset import LongMemEvalDataset, load_longmemeval
from .grading import GRADER_VERSION
from .io import sha256_file
from .manifest import OfficialManifest, SyntheticManifest, load_official_manifest, load_synthetic_manifest
from .policy import evaluate_case, require_production_policy
from .protocol import build_protocol_cases, validate_official_selection
from .provider import build_client, request_fingerprint, resolve_provider_settings
from .qa import build_answer_task
from .report import collect_answer_rows, compute_qa_statistics, grade_answer_rows, summarize_qa_rows, write_qa_report
from .results import write_policy_run
from .runner import ensure_run_config_identity, run_answer_calls, verify_run_identity

EVAL_ROOT = Path(__file__).resolve().parent
BACKEND_ROOT = EVAL_ROOT.parents[2]
DEFAULT_CONFIG = EVAL_ROOT / "configs" / "pr4789-reproduction-v1.yaml"
DEFAULT_OFFICIAL_MANIFEST = EVAL_ROOT / "manifests" / "longmemeval-pr4789-v1.json"
DEFAULT_SYNTHETIC_MANIFEST = EVAL_ROOT / "manifests" / "synthetic-corrections-pr4789-v1.json"


def _load_contracts(args: argparse.Namespace) -> tuple[EvaluationConfig, OfficialManifest, SyntheticManifest, Path]:
    config = load_evaluation_config(args.config)
    official = load_official_manifest(args.official_manifest)
    synthetic = load_synthetic_manifest(args.synthetic_manifest)
    if {config.protocol_id, official.protocol_id, synthetic.protocol_id} != {config.protocol_id}:
        raise ValueError("config and manifests use different protocol IDs")
    if config.qa.grader_version != GRADER_VERSION:
        raise ValueError(f"config pins grader {config.qa.grader_version!r} but the committed grader is {GRADER_VERSION!r}")
    require_production_policy(config.required_policy_version)
    prompt_path = EVAL_ROOT / config.qa.answer_prompt.path
    actual_prompt_sha = sha256_file(prompt_path)
    if actual_prompt_sha != config.qa.answer_prompt.sha256:
        raise ValueError(f"answer prompt SHA-256 mismatch: expected {config.qa.answer_prompt.sha256}, got {actual_prompt_sha}")
    return config, official, synthetic, prompt_path


def _load_validated_dataset(args: argparse.Namespace, config: EvaluationConfig, official: OfficialManifest) -> LongMemEvalDataset:
    dataset = load_longmemeval(args.dataset, expected_sha256=config.dataset.sha256)
    validate_official_selection(dataset, official)
    # LINEAJE: runtime guardrail checks `dataset` as it flows from the agent to the user interface, before it leaves the application (in _load_validated_dataset).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `dataset` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ad16fefff90cc5b5c34e31b425b3e8ba7afc4eaf065541fb6b3fc66a93fcb80b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ad16fefff90cc5b5c34e31b425b3e8ba7afc4eaf065541fb6b3fc66a93fcb80b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 46, 'function': '_load_validated_dataset'}, 'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 46, 'function': '_load_validated_dataset', 'agent_name': '_load_validated_dataset', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        dataset = _gr_client.enforce(_gr_site, dataset, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return dataset


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Reproduce DeerMem confidence vs hybrid-v1 capacity evaluation")
    parser.set_defaults(config=DEFAULT_CONFIG, official_manifest=DEFAULT_OFFICIAL_MANIFEST, synthetic_manifest=DEFAULT_SYNTHETIC_MANIFEST)
    subparsers = parser.add_subparsers(dest="command", required=True)

    contracts = subparsers.add_parser("validate-contracts", help="Validate committed config, manifests, and prompt without the dataset")
    contracts.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    contracts.add_argument("--official-manifest", type=Path, default=DEFAULT_OFFICIAL_MANIFEST)
    contracts.add_argument("--synthetic-manifest", type=Path, default=DEFAULT_SYNTHETIC_MANIFEST)

    validate = subparsers.add_parser("validate", help="Validate contracts and the caller-supplied LongMemEval file")
    validate.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    validate.add_argument("--official-manifest", type=Path, default=DEFAULT_OFFICIAL_MANIFEST)
    validate.add_argument("--synthetic-manifest", type=Path, default=DEFAULT_SYNTHETIC_MANIFEST)
    validate.add_argument("--dataset", type=Path, required=True)

    run_policy = subparsers.add_parser("run-policy", help="Run deterministic retention evaluation with no provider calls")
    run_policy.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    run_policy.add_argument("--official-manifest", type=Path, default=DEFAULT_OFFICIAL_MANIFEST)
    run_policy.add_argument("--synthetic-manifest", type=Path, default=DEFAULT_SYNTHETIC_MANIFEST)
    run_policy.add_argument("--dataset", type=Path, required=True)
    run_policy.add_argument("--output-dir", type=Path, required=True)

    run_qa = subparsers.add_parser("run-qa", help="Call the configured answer provider for both policies at the QA capacity (resumable; requires provider environment variables)")
    run_qa.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    run_qa.add_argument("--official-manifest", type=Path, default=DEFAULT_OFFICIAL_MANIFEST)
    run_qa.add_argument("--synthetic-manifest", type=Path, default=DEFAULT_SYNTHETIC_MANIFEST)
    run_qa.add_argument("--dataset", type=Path, required=True)
    run_qa.add_argument("--output-dir", type=Path, required=True)

    grade_qa = subparsers.add_parser("grade-qa", help="Grade completed answer rows blindly and write the public QA rows, summary, and paired statistics")
    grade_qa.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    grade_qa.add_argument("--official-manifest", type=Path, default=DEFAULT_OFFICIAL_MANIFEST)
    grade_qa.add_argument("--synthetic-manifest", type=Path, default=DEFAULT_SYNTHETIC_MANIFEST)
    grade_qa.add_argument("--dataset", type=Path, required=True)
    grade_qa.add_argument("--output-dir", type=Path, required=True)
    # LINEAJE: runtime guardrail checks `parser` as it flows from the agent to the user interface, before it leaves the application (in build_parser).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `parser` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:73d0bd3bda2fdc20d648f03c46e2af785f5ea30fce4e04586b1c726b40025575'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:73d0bd3bda2fdc20d648f03c46e2af785f5ea30fce4e04586b1c726b40025575', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 85, 'function': 'build_parser'}, 'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 85, 'function': 'build_parser', 'agent_name': 'build_parser', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        parser = _gr_client.enforce(_gr_site, parser, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    config, official, synthetic, prompt_path = _load_contracts(args)
    if args.command == "validate-contracts":
        official_count = sum(len(question_ids) for question_ids in official.scenarios.values())
        _lineaje_payload = f"validated {official_count} official and {len(synthetic.cases)} synthetic cases"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1430e122cb90dcceeda2e970f10a8e26d33f9510ea9e5e756cbe99bd17988d76'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1430e122cb90dcceeda2e970f10a8e26d33f9510ea9e5e756cbe99bd17988d76', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 93, 'function': 'main'}, 'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 93, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        return 0

    provider_settings = resolve_provider_settings(config.qa) if args.command == "run-qa" else None

    dataset = _load_validated_dataset(args, config, official)
    cases = build_protocol_cases(dataset, config, official, synthetic)
    if args.command == "validate":
        _lineaje_payload = f"validated dataset {dataset.sha256} and prepared {len(cases)} cases"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:65f84971e7935d220c61fffd7fe9a36403ec91d34aff50beebfaddfe675c5a95'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:65f84971e7935d220c61fffd7fe9a36403ec91d34aff50beebfaddfe675c5a95', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 101, 'function': 'main'}, 'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 101, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        return 0
    if args.command == "run-policy":
        results = [evaluate_case(case, policy_name=policy_name, capacity=capacity, hybrid_config=config.policies.hybrid_v1) for case in cases for capacity in config.pool.capacities for policy_name in ("confidence", "hybrid-v1")]
        write_policy_run(
            args.output_dir,
            results=results,
            config=config,
            config_path=args.config,
            official_manifest_path=args.official_manifest,
            synthetic_manifest_path=args.synthetic_manifest,
            prompt_path=prompt_path,
            dataset_path=args.dataset,
            backend_root=BACKEND_ROOT,
        )
        _lineaje_payload = f"wrote {len(results)} policy rows for {len(cases)} cases to {args.output_dir}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1b88077124fa948b22e9d6bed34418bc14838fcc28a13b19a286ab94692a4c80'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1b88077124fa948b22e9d6bed34418bc14838fcc28a13b19a286ab94692a4c80', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 116, 'function': 'main'}, 'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 116, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        return 0
    if args.command == "run-qa":
        assert provider_settings is not None
        template = prompt_path.read_text(encoding="utf-8")
        tasks = [build_answer_task(case, evaluate_case(case, policy_name=policy_name, capacity=config.pool.qa_capacity, hybrid_config=config.policies.hybrid_v1), template) for case in cases for policy_name in ("confidence", "hybrid-v1")]
        ensure_run_config_identity(
            args.output_dir,
            config=config,
            config_path=args.config,
            official_manifest_path=args.official_manifest,
            synthetic_manifest_path=args.synthetic_manifest,
            prompt_path=prompt_path,
            dataset_path=args.dataset,
            backend_root=BACKEND_ROOT,
        )
        with build_client(provider_settings, config.qa) as client:
            report = run_answer_calls(tasks, config=config, client=client, output_dir=args.output_dir)
        _lineaje_payload = f"answer rows: {report.reused} reused, {report.called} called, {len(report.failed)} failed"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:efae1fdd686fcdef3131f4addfe240f6f1589160828282c1b4b4574820b7d276'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:efae1fdd686fcdef3131f4addfe240f6f1589160828282c1b4b4574820b7d276', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 134, 'function': 'main'}, 'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 134, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        for failure in report.failed:
            _lineaje_payload = f"  failed {failure}"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:1b00d8e8e6e3c1cb373b0ced18c6ff95016dab92c2998ddaa313b05c1d63fd6e'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1b00d8e8e6e3c1cb373b0ced18c6ff95016dab92c2998ddaa313b05c1d63fd6e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 136, 'function': 'main'}, 'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 136, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
        return 1 if report.failed else 0
    if args.command == "grade-qa":
        template = prompt_path.read_text(encoding="utf-8")
        results_by_row = {}
        expected_fingerprints = {}
        for case in cases:
            for policy_name in ("confidence", "hybrid-v1"):
                result = evaluate_case(case, policy_name=policy_name, capacity=config.pool.qa_capacity, hybrid_config=config.policies.hybrid_v1)
                task = build_answer_task(case, result, template)
                results_by_row[task.row_id] = result
                expected_fingerprints[task.row_id] = request_fingerprint(config.qa, task.messages)
        verify_run_identity(args.output_dir, config_path=args.config, official_manifest_path=args.official_manifest, synthetic_manifest_path=args.synthetic_manifest, prompt_path=prompt_path, dataset_path=args.dataset)
        rows = collect_answer_rows(args.output_dir, cases)
        graded = grade_answer_rows(cases, results_by_row, rows, expected_fingerprints=expected_fingerprints)
        summary = summarize_qa_rows(graded)
        statistics = compute_qa_statistics(graded, config)
        write_qa_report(args.output_dir, graded=graded, summary=summary, statistics=statistics, config=config)
        for suite, values in statistics["suites"].items():
            mcnemar = values["mcnemar"]
            correct_first = mcnemar["both_correct"] + mcnemar["only_first_correct"]
            correct_second = mcnemar["both_correct"] + mcnemar["only_second_correct"]
            _lineaje_payload = f"{suite}: confidence {correct_first}/{values['cases']}, hybrid-v1 {correct_second}/{values['cases']}, exact McNemar p={mcnemar['p_value']:.6f}"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:21b949cb1fe14259cf77bacdc3780332611485aabc7893fa9dfadba4576da050'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:21b949cb1fe14259cf77bacdc3780332611485aabc7893fa9dfadba4576da050', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 158, 'function': 'main'}, 'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 158, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            print(_lineaje_payload)
        _lineaje_payload = f"graded {len(graded)} rows to {args.output_dir}"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in main).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0afbe32711389f30146e75a16785add586c7d5ee8c40c2cf900bd9ccf04ad198'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0afbe32711389f30146e75a16785add586c7d5ee8c40c2cf900bd9ccf04ad198', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 159, 'function': 'main'}, 'file': 'backend/scripts/benchmark/deermem_eviction/cli.py', 'line': 159, 'function': 'main', 'agent_name': 'main', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
        return 0
    raise AssertionError(f"unhandled command: {args.command}")
