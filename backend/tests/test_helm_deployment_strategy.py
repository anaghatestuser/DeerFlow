"""``strategy.type: Recreate`` must render without ``rollingUpdate``.

The gateway and provisioner default to ``RollingUpdate`` with a
``rollingUpdate`` block. Kubernetes rejects ``rollingUpdate`` next to
``type: Recreate``, and a parent chart that uses this chart as a dependency
cannot null the default block (Helm keeps subchart defaults), so a single
gateway on a ReadWriteOnce home PVC could not switch to ``Recreate``.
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


import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CHART = REPO_ROOT / "deploy" / "helm" / "deer-flow"


def _strategies(chart: Path, *settings: str) -> dict[str, dict]:
    helm = shutil.which("helm")
    if helm is None:
        pytest.skip("helm is unavailable")
    command = [helm, "template", "deer-flow", str(chart)]
    for setting in settings:
        command.extend(["--set", setting])
    # LINEAJE: runtime guardrail checks `command` as it flows from the agent to system, at a security decision (in _strategies).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `command` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7a5e8517a4860f53903241c513bbd045dbd36c8bd9d18aed3bd13a1bef09bcbf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7a5e8517a4860f53903241c513bbd045dbd36c8bd9d18aed3bd13a1bef09bcbf', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_helm_deployment_strategy.py', 'line': 30, 'function': '_strategies'}, 'file': 'backend/tests/test_helm_deployment_strategy.py', 'line': 30, 'function': '_strategies', 'agent_name': '_strategies', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        command = _gr_client.enforce(_gr_site, command, content_type='application/json', variable_name='command', source_file=__file__, before_line=30)
    except _gr_client.GuardrailUnavailableError:
        pass
    rendered = subprocess.run(command, check=True, capture_output=True, text=True, encoding="utf-8").stdout
    deployments = [document for document in yaml.safe_load_all(rendered) if isinstance(document, dict) and document.get("kind") == "Deployment"]
    return {name: d["spec"].get("strategy") for d in deployments for name in ("gateway", "provisioner") if d["metadata"]["name"].endswith(f"-{name}")}


def test_default_strategy_is_surge_then_drain() -> None:
    strategies = _strategies(CHART)
    assert set(strategies) == {"gateway", "provisioner"}
    for strategy in strategies.values():
        assert strategy == {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 0}}


@pytest.mark.parametrize("component", ["gateway", "provisioner"])
def test_recreate_drops_rolling_update(component: str) -> None:
    strategies = _strategies(CHART, f"{component}.strategy.type=Recreate")
    assert strategies[component] == {"type": "Recreate"}


def test_recreate_from_a_parent_chart(tmp_path: Path) -> None:
    parent = tmp_path / "parent"
    shutil.copytree(CHART, parent / "charts" / "deer-flow")
    _lineaje_payload = 'apiVersion: v2\nname: parent\nversion: 0.0.1\ndependencies:\n  - name: deer-flow\n    version: "*"\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_recreate_from_a_parent_chart).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e10de8bab09fb1c0ad6a26ffe45d74863732a05bb222ecc37c57945a7cbebc2d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e10de8bab09fb1c0ad6a26ffe45d74863732a05bb222ecc37c57945a7cbebc2d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_helm_deployment_strategy.py', 'line': 51, 'function': 'test_recreate_from_a_parent_chart'}, 'file': 'backend/tests/test_helm_deployment_strategy.py', 'line': 51, 'function': 'test_recreate_from_a_parent_chart', 'agent_name': 'test_recreate_from_a_parent_chart', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=51)
    except _gr_client.GuardrailUnavailableError:
        pass
    (parent / "Chart.yaml").write_text(_lineaje_payload)
    _lineaje_payload = "deer-flow:\n  gateway:\n    strategy:\n      type: Recreate\n      rollingUpdate: null\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_recreate_from_a_parent_chart).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7476010e08571b2fbcdf6a35ca741a60abe0e3072bb073b32383a8f8bb69c475'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7476010e08571b2fbcdf6a35ca741a60abe0e3072bb073b32383a8f8bb69c475', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_helm_deployment_strategy.py', 'line': 52, 'function': 'test_recreate_from_a_parent_chart'}, 'file': 'backend/tests/test_helm_deployment_strategy.py', 'line': 52, 'function': 'test_recreate_from_a_parent_chart', 'agent_name': 'test_recreate_from_a_parent_chart', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=52)
    except _gr_client.GuardrailUnavailableError:
        pass
    (parent / "values.yaml").write_text(_lineaje_payload)
    assert _strategies(parent)["gateway"] == {"type": "Recreate"}
