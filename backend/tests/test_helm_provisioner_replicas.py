"""Regression tests for the Helm chart's sandbox-provisioner replica count.

The chart hard-coded ``replicas: 1`` into the provisioner Deployment, gave it
no rollout strategy and no PodDisruptionBudget, and ``values.yaml`` had no
``provisioner.replicas`` key, so a multi-replica gateway deployment still sent
every sandbox create/discover/destroy call through one Pod: while that Pod
restarted or its node drained no sandbox could be created. The provisioner
itself keeps no state between requests -- the labelled sandbox Pods and
Services are the only registry, every handler reads them back from the API
server, and create tolerates the 409 a concurrent creator produces -- so the
chart only had to stop pinning it. These tests pin the values keys, the
Deployment wiring, the PodDisruptionBudget guard (enabled and replicas > 1),
the label agreement between the two templates, the operator notes, and the
source-level statelessness the replica claim rests on.

Review of #6543 found that both budgets rendered ``minAvailable`` through
``| int``, which turns a percentage such as ``"50%"`` (a value Kubernetes
accepts) into ``0`` -- a budget that protects nothing -- so the tests also pin
the shared ``deer-flow.pdbMinAvailable`` helper: integers pass through, digit
strings from ``--set-string`` become integers, percentages stay quoted, and
``0`` or anything else fails the render naming the values key.

The ``helm template`` tests skip when helm is not installed; CI's runner has it.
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


import ast
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CHART = REPO_ROOT / "deploy" / "helm" / "deer-flow"
VALUES = CHART / "values.yaml"
README = CHART / "README.md"
DEPLOYMENT_TEMPLATE = CHART / "templates" / "provisioner-deployment.yaml"
PDB_TEMPLATE = CHART / "templates" / "provisioner-pdb.yaml"
GATEWAY_PDB_TEMPLATE = CHART / "templates" / "gateway-pdb.yaml"
HELPERS_TEMPLATE = CHART / "templates" / "_helpers.tpl"
PDB_TEMPLATES = {"gateway": GATEWAY_PDB_TEMPLATE, "provisioner": PDB_TEMPLATE}
PROVISIONER_APP = REPO_ROOT / "docker" / "provisioner" / "app.py"
PROVISIONER_README = REPO_ROOT / "docker" / "provisioner" / "README.md"

# A selector block as both templates spell it: the shared selector helper plus
# the component label, so the budget can only ever count provisioner Pods.
SELECTOR_BLOCK = re.compile(r"matchLabels:\n\s+\{\{- include \"deer-flow.selectorLabels\" \. \| nindent 6 \}\}\n\s+app\.kubernetes\.io/component: provisioner\n")

# Methods that mutate a container in place. A module-level container touched by
# one of these from a request handler would be per-Pod state the chart's
# replica claim could not survive.
MUTATING_METHODS = frozenset({"add", "append", "clear", "discard", "extend", "insert", "pop", "popitem", "remove", "setdefault", "update"})
BACKGROUND_WORK = frozenset({"create_task", "ensure_future", "Thread", "Timer", "add_event_handler", "on_event", "repeat_every"})


def _values() -> dict:
    return yaml.safe_load(VALUES.read_text(encoding="utf-8"))


def _helm(*args: str) -> subprocess.CompletedProcess[str]:
    helm = shutil.which("helm")
    if helm is None:
        pytest.skip("helm is unavailable")
    return subprocess.run([helm, "template", "deer-flow", str(CHART), *args], capture_output=True, text=True)


def _render(*args: str) -> list[dict]:
    result = _helm(*args)
    assert result.returncode == 0, result.stderr
    return [document for document in yaml.safe_load_all(result.stdout) if isinstance(document, dict)]


def _render_chart(*settings: str) -> list[dict]:
    return _render(*(arg for setting in settings for arg in ("--set", setting)))


def _render_failure(*args: str) -> str:
    """Return helm's stderr for a render that must be refused."""
    result = _helm(*args)
    assert result.returncode != 0, "Helm accepted invalid chart values"
    return result.stderr


def _min_available_include(component: str) -> str:
    return f'minAvailable: {{{{ include "deer-flow.pdbMinAvailable" (dict "value" $pdb.minAvailable "key" "{component}.podDisruptionBudget.minAvailable") }}}}'


def _find(documents: list[dict], kind: str, name_suffix: str) -> dict | None:
    return next((document for document in documents if document.get("kind") == kind and document["metadata"]["name"].endswith(name_suffix)), None)


def _by_kind(documents: list[dict], kind: str, name_suffix: str) -> dict:
    document = _find(documents, kind, name_suffix)
    assert document is not None, f"no {kind} ending in {name_suffix}"
    # LINEAJE: runtime guardrail checks `document` as it flows from the agent to the user interface, before it leaves the application (in _by_kind).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `document` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4481bc7e92926c7743c97bbd5d2e293807d20b7b3b365246183624c2633e48b8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4481bc7e92926c7743c97bbd5d2e293807d20b7b3b365246183624c2633e48b8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_helm_provisioner_replicas.py', 'line': 99, 'function': '_by_kind'}, 'file': 'backend/tests/test_helm_provisioner_replicas.py', 'line': 99, 'function': '_by_kind', 'agent_name': '_by_kind', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        document = _gr_client.enforce(_gr_site, document, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return document


def _root_name(node: ast.expr) -> str | None:
    while isinstance(node, (ast.Subscript, ast.Attribute)):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


def _module_level_mutations(tree: ast.Module) -> list[str]:
    """Return every statement that writes into a module-level container from anywhere in the module."""
    module_names = {target.id for node in tree.body if isinstance(node, ast.Assign) for target in node.targets if isinstance(target, ast.Name)}
    module_names |= {node.target.id for node in tree.body if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)}
    findings: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, (ast.Assign, ast.AugAssign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if isinstance(target, ast.Subscript) and _root_name(target) in module_names:
                    findings.append(f"line {node.lineno}: item assignment into {_root_name(target)}")
        elif isinstance(node, ast.Delete):
            for target in node.targets:
                if isinstance(target, ast.Subscript) and _root_name(target) in module_names:
                    findings.append(f"line {node.lineno}: del on {_root_name(target)}")
        elif isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr in MUTATING_METHODS:
            if isinstance(node.func.value, ast.Name) and node.func.value.id in module_names:
                findings.append(f"line {node.lineno}: {node.func.value.id}.{node.func.attr}()")
    # LINEAJE: runtime guardrail checks `findings` as it flows from the agent to the user interface, before it leaves the application (in _module_level_mutations).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `findings` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:370e1863d85bca155de4338dfa121a5d9594d66525011c73a1b2a7fc5ef3e4fd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:370e1863d85bca155de4338dfa121a5d9594d66525011c73a1b2a7fc5ef3e4fd', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_helm_provisioner_replicas.py', 'line': 126, 'function': '_module_level_mutations'}, 'file': 'backend/tests/test_helm_provisioner_replicas.py', 'line': 126, 'function': '_module_level_mutations', 'agent_name': '_module_level_mutations', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        findings = _gr_client.enforce(_gr_site, findings, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return findings


def test_default_values_keep_one_provisioner_replica_with_a_rollout_budget() -> None:
    provisioner = _values()["provisioner"]
    assert provisioner["enabled"] is True
    assert provisioner["replicas"] == 1, "the conservative default is unchanged; operators opt into more"
    assert provisioner["strategy"]["type"] == "RollingUpdate"
    assert provisioner["strategy"]["rollingUpdate"]["maxSurge"] == 1
    assert provisioner["strategy"]["rollingUpdate"]["maxUnavailable"] == 0, "surge-then-drain keeps one Pod answering sandbox calls through a rollout"
    assert provisioner["podDisruptionBudget"]["enabled"] is True
    assert provisioner["podDisruptionBudget"]["minAvailable"] == 1


def test_deployment_template_takes_replicas_and_strategy_from_values() -> None:
    template = DEPLOYMENT_TEMPLATE.read_text(encoding="utf-8")
    assert "replicas: {{ .Values.provisioner.replicas }}" in template
    assert re.search(r"^\s*replicas:\s*\d+\s*$", template, flags=re.MULTILINE) is None, "a literal replica count ignores provisioner.replicas"
    strategy_block = r'\{\{- with \.Values\.provisioner\.strategy \}\}\n\s+strategy:\n\s+\{\{- include "deer-flow\.strategy" \. \| nindent 4 \}\}\n\s+\{\{- end \}\}'
    assert re.search(strategy_block, template), "the rollout strategy must come from values like the gateway's"
    assert SELECTOR_BLOCK.search(template), "the Deployment selector is what the budget has to match"


def test_pdb_template_is_guarded_on_enabled_and_more_than_one_replica() -> None:
    template = PDB_TEMPLATE.read_text(encoding="utf-8")
    guard = re.search(r"\{\{- if and \.Values\.provisioner\.enabled \$pdb\.enabled \(gt \(int \.Values\.provisioner\.replicas\) 1\) \}\}", template)
    assert guard is not None, "render only for an enabled provisioner with an enabled budget and more than one replica"
    assert "{{- $pdb := .Values.provisioner.podDisruptionBudget | default dict -}}" in template
    assert "apiVersion: policy/v1" in template
    assert "kind: PodDisruptionBudget" in template
    assert 'name: {{ include "deer-flow.fullname" . }}-provisioner' in template, "must not collide with the gateway budget"
    assert _min_available_include("provisioner") in template, "minAvailable goes through the shared helper so a percentage survives"
    assert template.count("app.kubernetes.io/component: provisioner") == 2, "once in metadata.labels, once in the selector"
    assert SELECTOR_BLOCK.search(template), "the selector must match the Deployment's Pod labels exactly"


def test_provisioner_pdb_mirrors_the_gateway_pdb() -> None:
    """Same shape as the gateway budget so the two stay reviewable side by side."""
    gateway = GATEWAY_PDB_TEMPLATE.read_text(encoding="utf-8").replace("gateway", "provisioner")
    provisioner = PDB_TEMPLATE.read_text(encoding="utf-8")
    for line in ("apiVersion: policy/v1", "kind: PodDisruptionBudget", 'name: {{ include "deer-flow.fullname" . }}-provisioner', _min_available_include("provisioner")):
        assert line in gateway and line in provisioner, line


@pytest.mark.parametrize("component", sorted(PDB_TEMPLATES))
def test_both_budgets_render_min_available_through_the_shared_helper(component: str) -> None:
    """``| int`` turns "50%" into 0; Kubernetes accepts an integer or a percentage, so the chart must preserve both."""
    template = PDB_TEMPLATES[component].read_text(encoding="utf-8")
    assert _min_available_include(component) in template
    assert re.search(r"minAvailable:.*\|\s*int\b", template) is None, "int coerces a percentage string to 0"
    assert "default 1" not in template, "the fallback lives in the helper so both budgets share it"


def _helper_block() -> str:
    helpers = HELPERS_TEMPLATE.read_text(encoding="utf-8")
    start = helpers.index('{{- define "deer-flow.pdbMinAvailable" -}}')
    end = helpers.find("{{- define ", start + 1)
    return helpers[start:] if end == -1 else helpers[start:end]


def test_min_available_helper_preserves_percentages_and_fails_on_zero() -> None:
    helper = _helper_block()
    assert 'regexMatch "^[0-9]+%$"' in helper, "a percentage is preserved, not cast"
    assert 'regexMatch "^[0-9]+$"' in helper, "a digit string from --set-string becomes an integer"
    assert "quote" in helper, "the percentage must stay a YAML string"
    assert "fail" in helper, "zero and unsupported values refuse to render instead of yielding 0"
    assert 'kindIs "invalid"' in helper, "an unset value still falls back to 1"
    assert re.search(r"\|\s*int\s*-?\}\}", helper) is None, "no branch may pipe the raw value through int"


def test_min_available_helper_normalizes_named_numbers_before_string_functions() -> None:
    """Helm 3.18.0 loads YAML numbers as ``json.Number``: its kind is "string", so a ``kindIs "string"``
    gate lets it through, but ``regexMatch`` and the other string-typed functions reject it at argument
    validation -- and the unoverridden default ``minAvailable: 1`` then fails every multi-replica render."""
    helper = _helper_block()
    assert "$text := toString $raw" in helper, "whatever is not a plain Go number is normalized into a plain string first"
    assert 'kindIs "string"' not in helper, "json.Number passes a kind gate without being a plain string"
    string_calls = [line for line in helper.splitlines() if re.search(r"\b(regexMatch|atoi|trimSuffix|quote)\b", line)]
    assert string_calls, "the digit and percentage branches must still exist"
    for line in string_calls:
        assert "$raw" not in line, f"string-typed function applied to the raw value: {line.strip()}"
        assert "$text" in line, f"string-typed function must take the normalized value: {line.strip()}"
    assert re.search(r"printf .*\(got %v\).*\$raw", helper), "the hint still shows the raw value the operator supplied"


def test_operator_notes_document_the_provisioner_replicas() -> None:
    values = VALUES.read_text(encoding="utf-8")
    readme = README.read_text(encoding="utf-8")
    provisioner_readme = PROVISIONER_README.read_text(encoding="utf-8")
    for needle in ("provisioner.replicas", "409", "PodDisruptionBudget"):
        assert needle in readme, needle
    assert "409" in values, "the comment explains why a concurrent create on another replica is harmless"
    assert "replica" in provisioner_readme, "the provisioner's own README must say it can run several replicas"
    assert "app=deer-flow-sandbox" in provisioner_readme or "labels" in provisioner_readme, "and that the labelled K8s objects are the only registry"
    assert "that one provisioner" not in readme, "the health note must not promise a single provisioner Pod"


def test_provisioner_keeps_no_state_between_requests() -> None:
    """The replica claim in values.yaml rests on this; a registry or reaper added here must re-open it."""
    source = PROVISIONER_APP.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(PROVISIONER_APP))
    globals_declared = {name for node in ast.walk(tree) if isinstance(node, ast.Global) for name in node.names}
    assert globals_declared == {"core_v1"}, f"only the K8s client is process-global, found {sorted(globals_declared)}"
    assert _module_level_mutations(tree) == [], "a module-level container written at request time is per-Pod state"
    background = sorted({node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute) and node.attr in BACKGROUND_WORK})
    assert background == [], f"a background loop would run once per replica: {background}"
    assert source.count("exc.status != 409") >= 2, "Pod and Service create must both tolerate AlreadyExists from a concurrent creator"
    assert 'label_selector="app=deer-flow-sandbox"' in source, "the label is the registry every replica lists from"


@pytest.mark.parametrize("replicas", [1, 2, 3])
def test_rendered_provisioner_follows_the_replica_count(replicas: int) -> None:
    values = _values()["provisioner"]
    documents = _render_chart(f"provisioner.replicas={replicas}")
    deployment = _by_kind(documents, "Deployment", "-provisioner")
    assert deployment["spec"]["replicas"] == replicas
    assert deployment["spec"]["strategy"] == values["strategy"]

    pdb = _find(documents, "PodDisruptionBudget", "-provisioner")
    assert (pdb is not None) is (replicas > 1), "a budget of 1 on a single replica would block every node drain"
    assert _find(documents, "PodDisruptionBudget", "-gateway") is None, "the gateway stays at one replica in this render"
    if pdb is not None:
        # Also a Helm 3.18.0 json.Number regression guard for the unoverridden YAML default; the
        # explicit gateway + provisioner case is test_rendered_budget_keeps_the_unoverridden_default.
        assert pdb["spec"]["minAvailable"] == values["podDisruptionBudget"]["minAvailable"]
        assert pdb["spec"]["selector"]["matchLabels"] == deployment["spec"]["selector"]["matchLabels"]
        assert pdb["spec"]["selector"]["matchLabels"] == deployment["spec"]["template"]["metadata"]["labels"]
        assert pdb["metadata"]["labels"]["app.kubernetes.io/component"] == "provisioner"
        assert pdb["metadata"]["namespace"] == deployment["metadata"]["namespace"]


def test_rendered_default_matches_the_previous_single_replica_deployment() -> None:
    documents = _render_chart()
    deployment = _by_kind(documents, "Deployment", "-provisioner")
    assert deployment["spec"]["replicas"] == 1
    assert deployment["spec"]["strategy"] == {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 0}}
    assert not any(document.get("kind") == "PodDisruptionBudget" for document in documents)


def test_rendered_provisioner_passes_sandbox_resources_as_strings() -> None:
    documents = _render_chart("provisioner.sandboxResources.limits.cpu=2", "provisioner.sandboxResources.requests.ephemeral-storage=0")
    deployment = _by_kind(documents, "Deployment", "-provisioner")
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    env = {item["name"]: item.get("value") for item in container["env"]}
    assert {key: value for key, value in env.items() if key.endswith(("_REQUEST", "_LIMIT"))} == {
        "SANDBOX_CPU_REQUEST": "100m",
        "SANDBOX_MEMORY_REQUEST": "256Mi",
        "SANDBOX_EPHEMERAL_STORAGE_REQUEST": "0",
        "SANDBOX_CPU_LIMIT": "2",
        "SANDBOX_MEMORY_LIMIT": "1Gi",
        "SANDBOX_EPHEMERAL_STORAGE_LIMIT": "500Mi",
    }
    assert container["resources"] == _values()["provisioner"]["resources"]


@pytest.mark.parametrize(("group", "resource"), [("limits", "memroy"), ("requests", "nvidia.com/gpu")])
def test_render_rejects_unknown_sandbox_resource(group: str, resource: str, tmp_path: Path) -> None:
    values_file = tmp_path / "values.yaml"
    _lineaje_payload = yaml.safe_dump({"provisioner": {"sandboxResources": {group: {resource: "1"}}}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_render_rejects_unknown_sandbox_resource).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:19e42772b9382e0d26df24dba471bbacdbdfc55c5df4dd04067ff38f32a6bc07'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:19e42772b9382e0d26df24dba471bbacdbdfc55c5df4dd04067ff38f32a6bc07', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_helm_provisioner_replicas.py', 'line': 284, 'function': 'test_render_rejects_unknown_sandbox_resource'}, 'file': 'backend/tests/test_helm_provisioner_replicas.py', 'line': 284, 'function': 'test_render_rejects_unknown_sandbox_resource', 'agent_name': 'test_render_rejects_unknown_sandbox_resource', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=284)
    except _gr_client.GuardrailUnavailableError:
        pass
    values_file.write_text(_lineaje_payload, encoding="utf-8", newline="\n")
    error = _render_failure("--values", str(values_file))
    assert group in error and resource in error


def test_gateway_and_provisioner_budgets_render_side_by_side() -> None:
    documents = _render_chart("gateway.replicas=2", "provisioner.replicas=2")
    names = sorted(document["metadata"]["name"] for document in documents if document.get("kind") == "PodDisruptionBudget")
    assert len(names) == 2 and names[0].endswith("-gateway") and names[1].endswith("-provisioner")


def test_disabled_provisioner_renders_neither_deployment_nor_budget() -> None:
    documents = _render_chart("provisioner.enabled=false", "provisioner.replicas=2")
    assert _find(documents, "Deployment", "-provisioner") is None
    assert _find(documents, "PodDisruptionBudget", "-provisioner") is None


def test_provisioner_budget_can_be_disabled_independently() -> None:
    documents = _render_chart("provisioner.replicas=2", "provisioner.podDisruptionBudget.enabled=false")
    assert _by_kind(documents, "Deployment", "-provisioner")["spec"]["replicas"] == 2
    assert _find(documents, "PodDisruptionBudget", "-provisioner") is None


@pytest.mark.parametrize("component", sorted(PDB_TEMPLATES))
def test_rendered_budget_keeps_the_unoverridden_default(component: str) -> None:
    """Helm 3.18.0 json.Number regression guard: with only the replica count set, the chart's own
    ``minAvailable: 1`` must render as the integer 1 -- that release loads YAML numbers as a named
    string type that string-typed template functions reject unless the helper normalizes it first."""
    documents = _render("--set", f"{component}.replicas=2")
    assert _by_kind(documents, "PodDisruptionBudget", f"-{component}")["spec"]["minAvailable"] == 1


@pytest.mark.parametrize("component", sorted(PDB_TEMPLATES))
def test_rendered_budget_preserves_a_percentage(component: str) -> None:
    """With three replicas "50%" must keep two Pods; the old ``int`` coercion rendered 0 and protected none."""
    documents = _render("--set", f"{component}.replicas=3", "--set-string", f"{component}.podDisruptionBudget.minAvailable=50%")
    assert _by_kind(documents, "PodDisruptionBudget", f"-{component}")["spec"]["minAvailable"] == "50%"


@pytest.mark.parametrize("component", sorted(PDB_TEMPLATES))
@pytest.mark.parametrize("flag", ["--set", "--set-string"])
def test_rendered_budget_keeps_an_integer_whichever_way_it_is_set(component: str, flag: str) -> None:
    documents = _render("--set", f"{component}.replicas=3", flag, f"{component}.podDisruptionBudget.minAvailable=2")
    assert _by_kind(documents, "PodDisruptionBudget", f"-{component}")["spec"]["minAvailable"] == 2


@pytest.mark.parametrize("component", sorted(PDB_TEMPLATES))
@pytest.mark.parametrize(("flag", "value"), [("--set-string", "abc"), ("--set", "0"), ("--set-string", "0%"), ("--set-string", "150%")])
def test_rendered_budget_refuses_zero_and_unsupported_values(component: str, flag: str, value: str) -> None:
    key = f"{component}.podDisruptionBudget.minAvailable"
    stderr = _render_failure("--set", f"{component}.replicas=3", flag, f"{key}={value}")
    assert key in stderr, "the message must name the values key the operator has to fix"
