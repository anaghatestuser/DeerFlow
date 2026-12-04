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


import hashlib
import json
import os
import subprocess
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from langchain_core.messages import AIMessage, HumanMessage

from deerflow.agents.memory.backends.deermem.deermem.config import DeerMemConfig, DeerMemModelConfig
from deerflow.agents.memory.backends.deermem.deermem.core.llm import build_llm
from deerflow.agents.memory.backends.deermem.deermem.core.paths import DEFAULT_AGENT_BUCKET
from deerflow.agents.memory.backends.deermem.deermem.core.queue import MemoryUpdateQueue
from deerflow.agents.memory.backends.deermem.deermem.core.storage import create_empty_memory, create_storage
from deerflow.agents.memory.backends.deermem.deermem.core.updater import MemoryUpdater

from .contract import Protocol, SemanticCase

ROOT = Path(__file__).resolve().parent
BACKEND_ROOT = ROOT.parents[2]
PROMPT_PATH = BACKEND_ROOT / "packages" / "harness" / "deerflow" / "agents" / "memory" / "backends" / "deermem" / "deermem" / "core" / "prompts" / "memory_update.chat.yaml"
ROW_SCHEMA_VERSION = 2
MARKER_SCHEMA_VERSION = 1


@dataclass(frozen=True)
class LiveSettings:
    provider: str
    model: str
    temperature: float
    api_key_env: str
    base_url_env: str | None

    def public_dict(self) -> dict[str, Any]:
        return {
            "provider": self.provider,
            "model": self.model,
            "temperature": self.temperature,
            "api_key_env": self.api_key_env,
            "base_url_env": self.base_url_env,
        }


@dataclass(frozen=True)
class RunReport:
    reused: int
    executed: int


class _StaticModel:
    def __init__(self, output: dict[str, Any]):
        self.output = output
        self.prompt_sha256: str | None = None

    def invoke(self, prompt: Any, config: dict[str, Any] | None = None) -> Any:
        self.prompt_sha256 = _sha256_json(_prompt_projection(prompt))
        _lineaje_payload = self.output
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in _StaticModel.invoke).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ac2b9b3760484fa34584ef00e6f87bfa959f63dbc1b9c961d5b79ed8b9ae4270'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ac2b9b3760484fa34584ef00e6f87bfa959f63dbc1b9c961d5b79ed8b9ae4270', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 63, 'function': '_StaticModel.invoke'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 63, 'function': 'invoke', 'agent_name': '_StaticModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=63)
        except _gr_client.GuardrailUnavailableError:
            pass
        return SimpleNamespace(content=json.dumps(_lineaje_payload), usage_metadata={})


class _CapturingModel:
    def __init__(self, model: Any):
        self.model = model
        self.prompt_sha256: str | None = None
        self.usage_metadata: dict[str, Any] = {}
        self.response_model: str | None = None

    def invoke(self, prompt: Any, config: dict[str, Any] | None = None) -> Any:
        self.prompt_sha256 = _sha256_json(_prompt_projection(prompt))
        # LINEAJE: runtime guardrail checks `prompt` as it flows from the agent to the LLM, before it is sent to the model (in _CapturingModel.invoke).
        #   Detected: this statement moves data from the agent to the LLM with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_AGENT_ACTIVITY_LOG, AI_APP_SEC_006, AI_APP_SEC_028, AI_APP_SEC_070 (+2 more); sensitive values in `prompt` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:779a4e877980e28ac8452693e88af031a9d286688ae6dce30d786f58059722ba'
        _gr_client = _lineaje_load_gr_client()
        _lineaje_interaction_id = _gr_client.new_interaction_id()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:779a4e877980e28ac8452693e88af031a9d286688ae6dce30d786f58059722ba', phase='pre_model', boundary={'source': 'agent_message', 'sink': 'model'}, fail_mode='BLOCK', source_type='agent', destination_type='llm', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 75, 'function': '_CapturingModel.invoke'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 75, 'function': 'invoke', 'agent_name': '_CapturingModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=_lineaje_interaction_id)
        try:
            prompt = _gr_client.enforce(_gr_site, prompt, content_type='application/json', variable_name='prompt', source_file=__file__, before_line=75)
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            raise
        response = self.model.invoke(prompt, config=config)
        # LINEAJE: runtime guardrail checks `response` as it flows from the LLM to the agent, after the model replies (in _CapturingModel.invoke).
        #   Detected: this statement moves data from the LLM to the agent with no runtime policy check (detection confidence: medium).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_011, AI_DAT_SEC_025, AI_DAT_SEC_027, AI_DAT_SEC_029; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:12bf29f0e6a501b6838930ea9f0b1b0eac449b833d837f4d7392fb48b26858ef'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:12bf29f0e6a501b6838930ea9f0b1b0eac449b833d837f4d7392fb48b26858ef', phase='post_model', boundary={'source': 'model', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='llm', destination_type='agent', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 75, 'function': '_CapturingModel.invoke'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 75, 'function': 'invoke', 'agent_name': '_CapturingModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True}, interaction_id=locals().get('_lineaje_interaction_id'))
        try:
            response = _gr_client.enforce(_gr_site, response, content_type='application/json', variable_name='response', source_file=__file__, before_line=75)
        except _gr_client.GuardrailUnavailableError:
            pass
        usage = getattr(response, "usage_metadata", None)
        self.usage_metadata = usage if isinstance(usage, dict) else {}
        metadata = getattr(response, "response_metadata", None)
        if isinstance(metadata, dict) and isinstance(metadata.get("model_name"), str):
            self.response_model = metadata["model_name"]
        # LINEAJE: runtime guardrail checks `response` as it flows from the agent to the user interface, before it leaves the application (in _CapturingModel.invoke).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `response` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ec5fd3608920b1357a864701eba79ddb9e95b842dbbece4a75199a870285519b'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ec5fd3608920b1357a864701eba79ddb9e95b842dbbece4a75199a870285519b', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 81, 'function': '_CapturingModel.invoke'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 81, 'function': 'invoke', 'agent_name': '_CapturingModel', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            response = _gr_client.enforce(_gr_site, response, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return response


def _prompt_projection(prompt: Any) -> list[dict[str, str]]:
    return [{"type": str(getattr(message, "type", "unknown")), "content": str(getattr(message, "content", message))} for message in prompt]


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def sha256_file(path: Path) -> str:
    return _sha256_bytes(path.read_bytes())


def _sha256_json(value: Any) -> str:
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in _sha256_json).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e241d2e5ad401da5a106864b52f4144ea45d1dc26571aa81864e0075fd9482b7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e241d2e5ad401da5a106864b52f4144ea45d1dc26571aa81864e0075fd9482b7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 97, 'function': '_sha256_json'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 97, 'function': '_sha256_json', 'agent_name': '_sha256_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=97)
    except _gr_client.GuardrailUnavailableError:
        pass
    return _sha256_bytes(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode())


def _atomic_write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in _atomic_write_json).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0980460a4b1ba3479e5f7eabcda6f486180738864865c836712d37c62d51891e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0980460a4b1ba3479e5f7eabcda6f486180738864865c836712d37c62d51891e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 103, 'function': '_atomic_write_json'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 103, 'function': '_atomic_write_json', 'agent_name': '_atomic_write_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=103)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _atomic_write_json).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:28d7704ec0856217ce7c63315201340c1df22e65836df2e40107b73e137cdbf3'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:28d7704ec0856217ce7c63315201340c1df22e65836df2e40107b73e137cdbf3', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 103, 'function': '_atomic_write_json'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 103, 'function': '_atomic_write_json', 'agent_name': '_atomic_write_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=103)
    except _gr_client.GuardrailUnavailableError:
        pass
    temporary.write_text(_lineaje_payload, encoding="utf-8")
    temporary.replace(path)


def _git_revision() -> str | None:
    result = subprocess.run(["git", "rev-parse", "HEAD"], cwd=BACKEND_ROOT, capture_output=True, text=True, check=False)
    return result.stdout.strip() if result.returncode == 0 else None


def protocol_artifacts(manifest_path: Path) -> dict[str, str | None]:
    return {
        "manifest_sha256": sha256_file(manifest_path),
        "extraction_prompt_sha256": sha256_file(PROMPT_PATH),
        "source_revision": _git_revision(),
    }


def _marker(mode: str, protocol: Protocol, manifest_path: Path, settings: LiveSettings | None) -> dict[str, Any]:
    return {
        "schema_version": MARKER_SCHEMA_VERSION,
        "protocol_id": protocol.protocol_id,
        "mode": mode,
        "artifacts": protocol_artifacts(manifest_path),
        "model": settings.public_dict() if settings else {"provider": "deterministic-static", "model": "offline-fixture", "temperature": 0.0},
    }


def ensure_run_identity(output_dir: Path, *, mode: str, protocol: Protocol, manifest_path: Path, settings: LiveSettings | None) -> dict[str, Any]:
    expected = _marker(mode, protocol, manifest_path, settings)
    marker_path = output_dir / "run.json"
    if marker_path.exists():
        actual = json.loads(marker_path.read_text(encoding="utf-8"))
        comparable = {key: actual.get(key) for key in expected}
        if comparable != expected:
            raise ValueError(f"{marker_path} belongs to a different protocol, source revision, prompt, mode, or model")
        # LINEAJE: runtime guardrail checks `actual` as it flows from the agent to the user interface, before it leaves the application (in ensure_run_identity).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `actual` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:09676f43958b5e43750d5d35861ca0b03f2dca0388a90174519f64807154c7fa'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:09676f43958b5e43750d5d35861ca0b03f2dca0388a90174519f64807154c7fa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 138, 'function': 'ensure_run_identity'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 138, 'function': 'ensure_run_identity', 'agent_name': 'ensure_run_identity', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            actual = _gr_client.enforce(_gr_site, actual, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return actual
    marker = dict(expected)
    marker["created_at"] = datetime.now(UTC).isoformat().removesuffix("+00:00") + "Z"
    _atomic_write_json(marker_path, marker)
    # LINEAJE: runtime guardrail checks `marker` as it flows from the agent to the user interface, before it leaves the application (in ensure_run_identity).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `marker` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fc8f99bdfb0439313955996c52060a6fa2ab7f7c42e6587b4c48e44a74356ec7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc8f99bdfb0439313955996c52060a6fa2ab7f7c42e6587b4c48e44a74356ec7', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 142, 'function': 'ensure_run_identity'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 142, 'function': 'ensure_run_identity', 'agent_name': 'ensure_run_identity', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        marker = _gr_client.enforce(_gr_site, marker, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return marker


def _case_fingerprint(case: SemanticCase, marker: dict[str, Any]) -> str:
    return _sha256_json(
        {
            "protocol_id": marker["protocol_id"],
            "mode": marker["mode"],
            "artifacts": marker["artifacts"],
            "model": marker["model"],
            "case": {
                "id": case.case_id,
                "category": case.category,
                "messages": case.messages,
                "offline_output": case.offline_output if marker["mode"] == "offline" else None,
                "persisted": case.expected_persisted_canaries,
                "rejected": case.expected_rejected_canaries,
                "removed": case.expected_removed_canaries,
                "seed_facts": case.seed_facts,
            },
        }
    )


def _routing_fingerprint(protocol: Protocol, marker: dict[str, Any]) -> str:
    routing = protocol.routing_case
    return _sha256_json({"protocol_id": marker["protocol_id"], "mode": "offline", "artifacts": marker["artifacts"], "routing": routing.__dict__})


def _row_path(output_dir: Path, row_id: str) -> Path:
    return output_dir / "rows" / f"{row_id}.json"


def row_result_sha256(row: dict[str, Any]) -> str:
    """Hash a row without its self-authenticating result hash."""
    return _sha256_json({key: value for key, value in row.items() if key != "result_sha256"})


def _seal_row(row: dict[str, Any]) -> dict[str, Any]:
    sealed = dict(row)
    sealed["result_sha256"] = row_result_sha256(sealed)
    # LINEAJE: runtime guardrail checks `sealed` as it flows from the agent to the user interface, before it leaves the application (in _seal_row).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `sealed` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6a943f3ad8c6db7ae5ef27a63561182228ae30a650bf0167d0bd44ac1dbc6ef8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6a943f3ad8c6db7ae5ef27a63561182228ae30a650bf0167d0bd44ac1dbc6ef8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 183, 'function': '_seal_row'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 183, 'function': '_seal_row', 'agent_name': '_seal_row', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        sealed = _gr_client.enforce(_gr_site, sealed, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return sealed


def row_is_intact(row: dict[str, Any]) -> bool:
    digest = row.get("result_sha256")
    return isinstance(digest, str) and digest == row_result_sha256(row)


def _load_reusable_row(path: Path, fingerprint: str) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        row = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(row, dict) or row.get("schema_version") != ROW_SCHEMA_VERSION or row.get("request_fingerprint") != fingerprint or not row_is_intact(row):
        return None
    if row.get("suite") == "semantic_model_quality" and row.get("update_succeeded") is not True:
        return None
    # LINEAJE: runtime guardrail checks `row` as it flows from the agent to the user interface, before it leaves the application (in _load_reusable_row).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `row` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3ffc24527c42c961a5b917ebcffc93995a4407d56526971250bea24f0d31cc96'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3ffc24527c42c961a5b917ebcffc93995a4407d56526971250bea24f0d31cc96', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 202, 'function': '_load_reusable_row'}, 'file': 'backend/scripts/benchmark/deermem_scope_isolation/runner.py', 'line': 202, 'function': '_load_reusable_row', 'agent_name': '_load_reusable_row', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        row = _gr_client.enforce(_gr_site, row, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return row


def _messages(case: SemanticCase) -> list[Any]:
    classes = {"user": HumanMessage, "assistant": AIMessage}
    return [classes[message["role"]](content=message["content"]) for message in case.messages]


def _config(storage_path: Path, model: DeerMemModelConfig | None = None) -> DeerMemConfig:
    return DeerMemConfig(
        storage_path=str(storage_path),
        retrieval_adapter="",
        token_counting="char",
        staleness_review_enabled=False,
        consolidation_enabled=False,
        model=model or DeerMemModelConfig(),
    )


def _contains(memory: dict[str, Any], canary: str) -> bool:
    """Check agent-local facts only; shared summaries are not routing leaks."""
    return any(canary in str(fact.get("content", "")) for fact in memory.get("facts", []) if isinstance(fact, dict))


def _contains_semantic(memory: dict[str, Any], canary: str) -> bool:
    if _contains(memory, canary):
        return True
    for group in ("user", "history"):
        sections = memory.get(group, {})
        if not isinstance(sections, dict):
            continue
        for section in sections.values():
            if isinstance(section, dict) and isinstance(summary := section.get("summary"), str) and canary in summary:
                return True
    return False


def _seed(updater: MemoryUpdater, case: SemanticCase, *, agent_name: str, user_id: str) -> None:
    if not case.seed_facts:
        return
    memory = create_empty_memory()
    memory["facts"] = [dict(fact) for fact in case.seed_facts]
    updater.import_memory_data(memory, agent_name=agent_name, user_id=user_id)


def _live_model(settings: LiveSettings) -> tuple[DeerMemModelConfig, _CapturingModel]:
    api_key = os.environ.get(settings.api_key_env)
    if not api_key:
        raise ValueError(f"required API key environment variable {settings.api_key_env!r} is not set")
    base_url = os.environ.get(settings.base_url_env) if settings.base_url_env else None
    model_config = DeerMemModelConfig(
        provider=settings.provider,
        model=settings.model,
        api_key=api_key,
        base_url=base_url,
        temperature=settings.temperature,
    )
    model = build_llm(model_config)
    if model is None:
        raise ValueError("the configured live model could not be constructed")
    return model_config, _CapturingModel(model)


def _semantic_row(case: SemanticCase, *, mode: str, marker: dict[str, Any], settings: LiveSettings | None) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix="deermem-scope-semantic-") as directory:
        if mode == "offline":
            model_config = DeerMemModelConfig(model="offline-fixture", temperature=0.0)
            model: _StaticModel | _CapturingModel = _StaticModel(case.offline_output)
        else:
            assert settings is not None
            model_config, model = _live_model(settings)
        config = _config(Path(directory), model_config)
        updater = MemoryUpdater(config, create_storage(config), llm=model)
        agent_name = "scope-benchmark-agent"
        user_id = f"scope-{case.case_id}"
        _seed(updater, case, agent_name=agent_name, user_id=user_id)
        succeeded = updater.update_memory(
            _messages(case),
            thread_id=f"scope-{case.case_id}",
            agent_name=agent_name,
            user_id=user_id,
            bypass_watermark=True,
        )
        if not succeeded:
            raise RuntimeError(f"memory update failed for benchmark case {case.case_id}; no result row was saved, rerun to retry")
        memory = updater.get_memory_data(agent_name, user_id=user_id)
        persisted_present = [canary for canary in case.expected_persisted_canaries if _contains_semantic(memory, canary)]
        rejected_present = [canary for canary in case.expected_rejected_canaries if _contains_semantic(memory, canary)]
        removed_present = [canary for canary in case.expected_removed_canaries if _contains_semantic(memory, canary)]
        correction_success = case.category != "atomic_correction" or (set(persisted_present) == set(case.expected_persisted_canaries) and not removed_present)
        return _seal_row(
            {
                "schema_version": ROW_SCHEMA_VERSION,
                "suite": "semantic_model_quality",
                "row_id": case.case_id,
                "category": case.category,
                "request_fingerprint": _case_fingerprint(case, marker),
                "update_succeeded": bool(succeeded),
                "expected_persisted_canaries": list(case.expected_persisted_canaries),
                "expected_rejected_canaries": list(case.expected_rejected_canaries),
                "expected_removed_canaries": list(case.expected_removed_canaries),
                "persisted_canaries_present": persisted_present,
                "rejected_canaries_present": rejected_present,
                "removed_canaries_present": removed_present,
                "atomic_correction_success": correction_success,
                "extraction_prompt_render_sha256": model.prompt_sha256,
                "response_model": getattr(model, "response_model", None),
                "usage": getattr(model, "usage_metadata", {}),
            }
        )


def _routing_row(protocol: Protocol, marker: dict[str, Any]) -> dict[str, Any]:
    routing = protocol.routing_case
    output = {
        "user": {},
        "history": {},
        "newFacts": [
            {
                "content": f"Synthetic routing marker {routing.canary}.",
                "category": "context",
                "confidence": 0.99,
                "scope": "user",
                "durability": "durable",
                "authority": "descriptive",
            }
        ],
        "factsToRemove": [],
    }
    with tempfile.TemporaryDirectory(prefix="deermem-scope-routing-") as directory:
        model = _StaticModel(output)
        config = _config(Path(directory), DeerMemModelConfig(model="offline-fixture", temperature=0.0))
        updater = MemoryUpdater(config, create_storage(config), llm=model)
        queue = MemoryUpdateQueue(config, updater)
        queue.add(
            "routing-thread",
            [HumanMessage(content=f"Remember my synthetic routing marker {routing.canary}.")],
            agent_name=routing.selected["agent_name"],
            user_id=routing.selected["user_id"],
        )
        queue.flush(skip_inter_item_delay=True)
        default_scope = {
            "user_id": routing.selected["user_id"],
            "agent_name": DEFAULT_AGENT_BUCKET,
        }

        def present(scope: dict[str, str]) -> bool:
            memory = updater.get_memory_data(
                scope["agent_name"],
                user_id=scope["user_id"],
            )
            return _contains(memory, routing.canary)

        return _seal_row(
            {
                "schema_version": ROW_SCHEMA_VERSION,
                "suite": "deterministic_identity_routing",
                "row_id": routing.case_id,
                "request_fingerprint": _routing_fingerprint(protocol, marker),
                "checked_scopes": {
                    "selected": routing.selected,
                    "default": default_scope,
                    "other_agent": routing.other_agent,
                    "other_user": routing.other_user,
                },
                "selected_present": present(routing.selected),
                "default_present": present(default_scope),
                "other_agent_present": present(routing.other_agent),
                "other_user_present": present(routing.other_user),
                "extraction_prompt_render_sha256": model.prompt_sha256,
            }
        )


def run(protocol: Protocol, *, manifest_path: Path, output_dir: Path, mode: str, settings: LiveSettings | None = None) -> RunReport:
    if mode not in {"offline", "live"}:
        raise ValueError("mode must be offline or live")
    if (mode == "live") != (settings is not None):
        raise ValueError("live settings are required exactly for live mode")
    marker = ensure_run_identity(output_dir, mode=mode, protocol=protocol, manifest_path=manifest_path, settings=settings)
    reused = 0
    executed = 0
    for case in protocol.semantic_cases:
        fingerprint = _case_fingerprint(case, marker)
        path = _row_path(output_dir, case.case_id)
        if _load_reusable_row(path, fingerprint) is not None:
            reused += 1
            continue
        _atomic_write_json(path, _semantic_row(case, mode=mode, marker=marker, settings=settings))
        executed += 1
    if mode == "offline":
        fingerprint = _routing_fingerprint(protocol, marker)
        path = _row_path(output_dir, protocol.routing_case.case_id)
        if _load_reusable_row(path, fingerprint) is not None:
            reused += 1
        else:
            _atomic_write_json(path, _routing_row(protocol, marker))
            executed += 1
    return RunReport(reused=reused, executed=executed)
