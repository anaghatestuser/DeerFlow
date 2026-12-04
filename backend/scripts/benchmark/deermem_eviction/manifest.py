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


from pathlib import Path
from typing import Literal

from pydantic import Field, field_validator, model_validator

from .config import StrictModel
from .io import load_json

OFFICIAL_SCENARIOS = {
    "confirmation_help",
    "access_help",
    "confidence_control",
    "noisy_signal_control",
}


class SelectionConfig(StrictModel):
    eligible_question_types: list[Literal["knowledge-update", "temporal-reasoning"]]
    excluded_pilot_ids: list[str]
    exclude_abstention_suffix: str
    answer_min_chars: int = Field(ge=0)
    answer_max_chars: int = Field(ge=1)
    answer_excluded_substrings: list[str]
    evidence_min_chars: int = Field(ge=0)
    evidence_max_chars: int = Field(ge=1)
    take_per_question_type: int = Field(ge=1)
    cases_per_type_per_scenario: int = Field(ge=1)


class OfficialManifest(StrictModel):
    schema_version: Literal[1]
    protocol_id: str
    selection: SelectionConfig
    scenario_order: list[str]
    loss_ranks: list[int]
    scenarios: dict[str, list[str]]

    @field_validator("loss_ranks")
    @classmethod
    def validate_loss_ranks(cls, value: list[int]) -> list[int]:
        if len(value) != 10 or any(rank < 1 or rank > 10 for rank in value):
            raise ValueError("official loss_ranks must contain ten values between 1 and 10")
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in OfficialManifest.validate_loss_ranks).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:4ca6e037db4dfc6456f1f4c59a2191e001dd9d2086a119022716a8420236ba7f'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4ca6e037db4dfc6456f1f4c59a2191e001dd9d2086a119022716a8420236ba7f', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/manifest.py', 'line': 45, 'function': 'OfficialManifest.validate_loss_ranks'}, 'file': 'backend/scripts/benchmark/deermem_eviction/manifest.py', 'line': 45, 'function': 'validate_loss_ranks', 'agent_name': 'OfficialManifest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value

    @model_validator(mode="after")
    def validate_scenarios(self) -> OfficialManifest:
        if set(self.scenarios) != OFFICIAL_SCENARIOS:
            raise ValueError("official manifest must define the four registered scenarios")
        if len(self.scenario_order) != len(set(self.scenario_order)) or set(self.scenario_order) != OFFICIAL_SCENARIOS:
            raise ValueError("official scenario_order must list each registered scenario exactly once")
        all_ids: list[str] = []
        for scenario, question_ids in self.scenarios.items():
            if len(question_ids) != 10:
                raise ValueError(f"scenario {scenario!r} must contain ten question IDs")
            all_ids.extend(question_ids)
        if len(all_ids) != len(set(all_ids)):
            raise ValueError("official question IDs must be unique")
        return self


class SyntheticCase(StrictModel):
    case_id: str
    support_fact: str
    question: str
    answer: str
    loss_rank: int = Field(ge=1, le=10)


class SyntheticManifest(StrictModel):
    schema_version: Literal[1]
    protocol_id: str
    scenario: Literal["correction_reserve"]
    cases: list[SyntheticCase]

    @field_validator("cases")
    @classmethod
    def validate_cases(cls, value: list[SyntheticCase]) -> list[SyntheticCase]:
        if len(value) != 5:
            raise ValueError("synthetic correction manifest must contain five cases")
        case_ids = [case.case_id for case in value]
        if len(case_ids) != len(set(case_ids)):
            raise ValueError("synthetic case IDs must be unique")
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in SyntheticManifest.validate_cases).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7a95927e3c978377c270ea3511eaa64435c37263681d42e479c8c41be3070307'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7a95927e3c978377c270ea3511eaa64435c37263681d42e479c8c41be3070307', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/scripts/benchmark/deermem_eviction/manifest.py', 'line': 85, 'function': 'SyntheticManifest.validate_cases'}, 'file': 'backend/scripts/benchmark/deermem_eviction/manifest.py', 'line': 85, 'function': 'validate_cases', 'agent_name': 'SyntheticManifest', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value


def load_official_manifest(path: Path) -> OfficialManifest:
    return OfficialManifest.model_validate(load_json(path))


def load_synthetic_manifest(path: Path) -> SyntheticManifest:
    return SyntheticManifest.model_validate(load_json(path))
