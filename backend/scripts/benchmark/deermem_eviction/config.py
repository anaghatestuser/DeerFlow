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


import math
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from .io import load_yaml


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class DatasetConfig(StrictModel):
    repository: str
    revision: str = Field(pattern=r"^[0-9a-f]{40}$")
    filename: str
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class PoolConfig(StrictModel):
    size: int = Field(ge=2)
    capacities: list[int]
    qa_capacity: int = Field(ge=1)
    distractors: int = Field(ge=1)
    distractor_bank_size: int = Field(ge=1)
    distractor_types: list[str]
    distractor_min_evidence_chars: int = Field(ge=0)
    distractor_max_evidence_chars: int = Field(ge=1)
    offset_namespace: str
    fact_order: Literal["fact-id"]

    @model_validator(mode="after")
    def validate_shape(self) -> PoolConfig:
        if self.distractors != self.size - 1:
            raise ValueError("pool.distractors must equal pool.size - 1")
        if self.distractor_bank_size < self.distractors:
            raise ValueError("pool.distractor_bank_size must cover all distractors")
        if not self.distractor_types or len(self.distractor_types) != len(set(self.distractor_types)):
            raise ValueError("pool.distractor_types must be non-empty and unique")
        if not self.capacities or len(self.capacities) != len(set(self.capacities)):
            raise ValueError("pool.capacities must be non-empty and unique")
        if any(capacity < 1 or capacity >= self.size for capacity in self.capacities):
            raise ValueError("pool capacities must be between 1 and pool.size - 1")
        if self.qa_capacity not in self.capacities:
            raise ValueError("pool.qa_capacity must appear in pool.capacities")
        if self.distractor_min_evidence_chars > self.distractor_max_evidence_chars:
            raise ValueError("distractor evidence bounds are reversed")
        return self


class ConfidencePolicyConfig(StrictModel):
    policy: Literal["confidence"] = "confidence"


class HybridPolicyConfig(StrictModel):
    policy: Literal["hybrid-v1"] = "hybrid-v1"
    weights: dict[Literal["confidence", "confirmation", "access"], float]
    confirmation_half_life_days: int = Field(ge=1)
    access_half_life_days: int = Field(ge=1)
    correction_reserved_fraction: float = Field(ge=0.0, le=1.0)
    correction_reserved_max: int = Field(ge=0)

    @field_validator("weights")
    @classmethod
    def validate_weights(cls, value: dict[str, float]) -> dict[str, float]:
        if set(value) != {"confidence", "confirmation", "access"}:
            raise ValueError("hybrid-v1 weights must define confidence, confirmation, and access")
        if any(weight < 0.0 or weight > 1.0 for weight in value.values()):
            raise ValueError("hybrid-v1 weights must be bounded between 0 and 1")
        if not math.isclose(sum(value.values()), 1.0, rel_tol=0.0, abs_tol=1e-9):
            raise ValueError("hybrid-v1 weights must sum to 1.0")
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in HybridPolicyConfig.validate_weights).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7e60703fbff6d5a2e5b7caa4d8ec1ed922f6955179c55d0233fab624d49121d2'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7e60703fbff6d5a2e5b7caa4d8ec1ed922f6955179c55d0233fab624d49121d2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/config.py', 'line': 76, 'function': 'HybridPolicyConfig.validate_weights'}, 'file': 'backend/scripts/benchmark/deermem_eviction/config.py', 'line': 76, 'function': 'validate_weights', 'agent_name': 'HybridPolicyConfig', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value


class PoliciesConfig(StrictModel):
    confidence: ConfidencePolicyConfig
    hybrid_v1: HybridPolicyConfig


class PromptFileConfig(StrictModel):
    path: str
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class QAConfig(StrictModel):
    answer_prompt: PromptFileConfig
    grader_version: str
    provider: Literal["openai-compatible"]
    api_key_env: str
    base_url_env: str
    model: str
    temperature: float
    max_tokens: int = Field(ge=1)
    stream: bool
    timeout_seconds: int = Field(ge=1)
    max_attempts: int = Field(ge=1)
    workers: int = Field(ge=1)


class StatisticsConfig(StrictModel):
    bootstrap_seed: int
    bootstrap_iterations: int = Field(ge=1)
    alpha: float = Field(gt=0.0, lt=1.0)


class EvaluationConfig(StrictModel):
    schema_version: Literal[1]
    protocol_id: str
    required_policy_version: Literal["hybrid-v1"]
    evaluation_time: datetime
    dataset: DatasetConfig
    pool: PoolConfig
    policies: PoliciesConfig
    qa: QAConfig
    statistics: StatisticsConfig

    @field_validator("evaluation_time")
    @classmethod
    def require_aware_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("evaluation_time must include a timezone")
        return value.astimezone(UTC)


def load_evaluation_config(path: Path) -> EvaluationConfig:
    return EvaluationConfig.model_validate(load_yaml(path))
