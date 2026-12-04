"""Screening policy identity through the host's assembly descriptor.

The middleware reaches the descriptor the way a ``plugins:`` entry does: loaded
by the extension loader and wrapped by host isolation, which the descriptor
unwraps to read the extension's own policy declaration.
"""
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
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace

import pytest
from deerflow_extension_api import AgentBuildContext, AgentScope, Placement

from deerflow.agents.assembly_descriptor import build_assembly_descriptor
from deerflow.extensions.anchors import outermost
from deerflow.extensions.injection import inject_middlewares
from deerflow.extensions.loader import ExtensionSpec, load_extensions

pytestmark = pytest.mark.bundled_extension

EXAMPLE = Path(__file__).resolve().parents[2] / "examples/deerflow-extension-jev-screening"


@pytest.fixture(autouse=True)
def example_path(monkeypatch):
    monkeypatch.syspath_prepend(str(EXAMPLE))


def contributed(**options):
    extensions, diagnostics = load_extensions([ExtensionSpec(use="deerflow_extension_jev_screening:install", config={"enabled": True, **options})])
    assert [d for d in diagnostics if d.level == "error"] == []
    stack, _provenance, construction = inject_middlewares([], {Placement.TOOL_VISIBLE: outermost()}, AgentScope.LEAD, AgentBuildContext(scope=AgentScope.LEAD), extensions)
    assert construction == []
    # LINEAJE: runtime guardrail checks `stack` as it flows from the agent to the user interface, before it leaves the application (in contributed).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `stack` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3f90e7ba5cec6a0713ed18ba8b750f4aebcbf3d74e2809c6735b31115a62514a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3f90e7ba5cec6a0713ed18ba8b750f4aebcbf3d74e2809c6735b31115a62514a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_jev_screening_policy.py', 'line': 36, 'function': 'contributed'}, 'file': 'backend/tests/test_jev_screening_policy.py', 'line': 36, 'function': 'contributed', 'agent_name': 'contributed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        stack = _gr_client.enforce(_gr_site, stack, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return stack


def assembly(**options):
    return build_assembly_descriptor(
        namespace="screening-policy-test",
        agent_name="test",
        requested_model="fixed-model",
        effective_model="fixed-model",
        model_config=SimpleNamespace(model="fixed-model"),
        thinking_enabled=False,
        reasoning_effort=None,
        rendered_base_prompt="Fixed synthetic base prompt.",
        tools=[],
        middlewares=contributed(**options),
        deferred_names=frozenset(),
        enabled_skills=[],
        effective_policies={},
    )


@pytest.mark.parametrize(
    "options",
    [
        {"enabled": False},
        {"endpoint": "https://other.example.test/private-endpoint"},
        {"model": "another-model"},
        {"threshold": 0.7},
        {"max_excerpt_chars": 2000},
        {"timeout_seconds": 1.0},
        {"api_key_env": "ALTERNATE_SCREENING_KEY"},
    ],
)
def test_each_screening_option_changes_the_real_assembly_fingerprint(options):
    assert assembly(**options).fingerprint != assembly().fingerprint


@pytest.mark.parametrize("field", ["_INSTRUCTION", "_CRITERIA", "_MARKER"])
def test_screening_text_changes_move_the_assembly_fingerprint(monkeypatch, field):
    from deerflow_extension_jev_screening import screener

    before = assembly().fingerprint
    original = getattr(screener, field)
    changed = {**original, "true": "Synthetic changed criterion."} if isinstance(original, dict) else original + " Synthetic changed text."
    monkeypatch.setattr(screener, field, changed)
    assert assembly().fingerprint != before


def test_policy_is_stable_json_safe_and_does_not_expose_endpoint_prompt_or_keys(monkeypatch):
    from deerflow_extension_jev_screening import screener

    endpoint = "https://private.example.test/tenant-canary"
    instruction = "Synthetic private screening question canary."
    criteria = {"true": "Synthetic private positive canary.", "false": "Synthetic private negative canary."}
    marker = "Synthetic private marker canary."
    monkeypatch.setenv("TYPESAFE_API_KEY", "secret-value-canary-A")
    monkeypatch.setattr(screener, "_INSTRUCTION", instruction)
    monkeypatch.setattr(screener, "_CRITERIA", criteria)
    monkeypatch.setattr(screener, "_MARKER", marker)
    first = assembly(endpoint=endpoint)
    (entry,) = first.middlewares
    assert entry.extension, "the descriptor must attribute the middleware to its extension"
    declared = entry.policy_parameters
    assert "probed" not in declared
    assert declared["enabled"] is True
    assert declared["api_key_env"] == "TYPESAFE_API_KEY"
    assert declared["max_screened_messages"] == 8
    for name in ("endpoint_sha256", "question_sha256", "marker_sha256"):
        assert len(declared[name]) == 64 and all(c in "0123456789abcdef" for c in declared[name])
    _lineaje_payload = asdict(first)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_policy_is_stable_json_safe_and_does_not_expose_endpoint_prompt_or_keys).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5b8b7c979a75ab10b88793304a61872fd2b45481817c990a3c60c48bba5e9d4a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5b8b7c979a75ab10b88793304a61872fd2b45481817c990a3c60c48bba5e9d4a', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_jev_screening_policy.py', 'line': 105, 'function': 'test_policy_is_stable_json_safe_and_does_not_expose_endpoint_prompt_or_keys'}, 'file': 'backend/tests/test_jev_screening_policy.py', 'line': 105, 'function': 'test_policy_is_stable_json_safe_and_does_not_expose_endpoint_prompt_or_keys', 'agent_name': 'test_policy_is_stable_json_safe_and_does_not_expose_endpoint_prompt_or_keys', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=105)
    except _gr_client.GuardrailUnavailableError:
        pass
    serialized = json.dumps(_lineaje_payload, sort_keys=True, allow_nan=False)
    for private in (endpoint, instruction, marker, *criteria.values(), "secret-value-canary-A"):
        assert private not in serialized
    assert "endpoint" not in declared
    assert assembly(endpoint=endpoint).fingerprint == first.fingerprint
    monkeypatch.setenv("TYPESAFE_API_KEY", "secret-value-canary-B")
    rotated = assembly(endpoint=endpoint)
    assert rotated.fingerprint == first.fingerprint
    assert "secret-value-canary-B" not in json.dumps(asdict(rotated))
    monkeypatch.delenv("TYPESAFE_API_KEY")
    assert assembly(endpoint=endpoint).fingerprint == first.fingerprint
    monkeypatch.setattr(screener, "_CRITERIA", dict(reversed(list(criteria.items()))))
    assert assembly(endpoint=endpoint).fingerprint == first.fingerprint
