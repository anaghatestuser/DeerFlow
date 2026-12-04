"""Each DeerFlow image can take its own tag; ``image.tag`` stays the default.

All three images shared ``image.tag``, so a backend rebuilt on top of a release
(extra packages, a local fix) forced a matching tag for the frontend and
provisioner images, which then had to be re-tagged copies of the release.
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


def _render(*settings: str, set_flag: str = "--set") -> subprocess.CompletedProcess[str]:
    helm = shutil.which("helm")
    if helm is None:
        pytest.skip("helm is unavailable")
    command = [helm, "template", "deer-flow", str(CHART), "--set", "image.registry=registry.example.com/team", "--set", "image.tag=v1.0.0"]
    for setting in settings:
        command.extend([set_flag, setting])
    return subprocess.run(command, check=False, capture_output=True, text=True, encoding="utf-8")


def _images(*settings: str, set_flag: str = "--set") -> dict[str, str]:
    result = _render(*settings, set_flag=set_flag)
    assert result.returncode == 0, result.stderr
    rendered = result.stdout
    deployments = [document for document in yaml.safe_load_all(rendered) if isinstance(document, dict) and document.get("kind") == "Deployment"]
    images = {}
    for deployment in deployments:
        for name in ("gateway", "frontend", "provisioner"):
            if deployment["metadata"]["name"].endswith(f"-{name}"):
                images[name] = deployment["spec"]["template"]["spec"]["containers"][0]["image"]
    assert set(images) == {"gateway", "frontend", "provisioner"}
    # LINEAJE: runtime guardrail checks `images` as it flows from the agent to the user interface, before it leaves the application (in _images).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `images` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b7762f386b319a2362c9fe9fa566222eab7b17d3d6b92381a8a1c1222af8322c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b7762f386b319a2362c9fe9fa566222eab7b17d3d6b92381a8a1c1222af8322c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_helm_image_tags.py', 'line': 42, 'function': '_images'}, 'file': 'backend/tests/test_helm_image_tags.py', 'line': 42, 'function': '_images', 'agent_name': '_images', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        images = _gr_client.enforce(_gr_site, images, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return images


def test_images_share_image_tag_by_default() -> None:
    assert _images() == {
        "gateway": "registry.example.com/team/deer-flow-backend:v1.0.0",
        "frontend": "registry.example.com/team/deer-flow-frontend:v1.0.0",
        "provisioner": "registry.example.com/team/deer-flow-provisioner:v1.0.0",
    }


@pytest.mark.parametrize(("name", "image"), [("gateway", "deer-flow-backend"), ("frontend", "deer-flow-frontend"), ("provisioner", "deer-flow-provisioner")])
def test_per_image_tag_overrides_only_that_image(name: str, image: str) -> None:
    images = _images(f"image.{name}Tag=v1.0.0-custom.1")
    assert images.pop(name) == f"registry.example.com/team/{image}:v1.0.0-custom.1"
    assert all(ref.endswith(":v1.0.0") for ref in images.values())


@pytest.mark.parametrize("name", ["gateway", "frontend", "provisioner"])
@pytest.mark.parametrize("value", ["20261118", "0"])
def test_numeric_per_image_tag_fails_the_render(name: str, value: str) -> None:
    # --set turns a digit string into an integer: printf would render
    # `%!s(int64=20261118)`, and `default` would silently drop 0.
    result = _render(f"image.{name}Tag={value}")
    assert result.returncode != 0
    assert f"image.{name}Tag must be a string" in result.stderr
    assert "--set-string" in result.stderr


def _render_as_subchart(tmp_path: Path, tag: str) -> subprocess.CompletedProcess[str]:
    helm = shutil.which("helm")
    if helm is None:
        pytest.skip("helm is unavailable")
    parent = tmp_path / "parent"
    shutil.copytree(CHART, parent / "charts" / "deer-flow")
    _lineaje_payload = "apiVersion: v2\nname: parent\nversion: 0.1.0\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _render_as_subchart).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ece84f9c9ea44a49c8cc84382c1cf713c76fc9c289275772741834f59f23a62f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ece84f9c9ea44a49c8cc84382c1cf713c76fc9c289275772741834f59f23a62f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_helm_image_tags.py', 'line': 77, 'function': '_render_as_subchart'}, 'file': 'backend/tests/test_helm_image_tags.py', 'line': 77, 'function': '_render_as_subchart', 'agent_name': '_render_as_subchart', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=77)
    except _gr_client.GuardrailUnavailableError:
        pass
    (parent / "Chart.yaml").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = f"deer-flow:\n  image:\n    gatewayTag: {tag}\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _render_as_subchart).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:adfef9c1c8e277920523ed84b3f5d7cb967273a2d37b55f354a148652c086060'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:adfef9c1c8e277920523ed84b3f5d7cb967273a2d37b55f354a148652c086060', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_helm_image_tags.py', 'line': 78, 'function': '_render_as_subchart'}, 'file': 'backend/tests/test_helm_image_tags.py', 'line': 78, 'function': '_render_as_subchart', 'agent_name': '_render_as_subchart', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=78)
    except _gr_client.GuardrailUnavailableError:
        pass
    (parent / "values.yaml").write_text(_lineaje_payload, encoding="utf-8")
    return subprocess.run([helm, "template", "parent", str(parent)], check=False, capture_output=True, text=True, encoding="utf-8")


@pytest.mark.parametrize("value", ["7.0", "0123"])
def test_numeric_per_image_tag_from_parent_chart_fails_the_render(tmp_path: Path, value: str) -> None:
    # Helm 3.18.0 passes an unquoted number from a parent chart's values to the
    # subchart as a json.Number (kind "string"): 7.0 and 0123 rendered as 7 and 83.
    result = _render_as_subchart(tmp_path, value)
    assert result.returncode != 0
    assert "image.gatewayTag must be a string" in result.stderr


def test_quoted_per_image_tag_from_parent_chart_renders(tmp_path: Path) -> None:
    result = _render_as_subchart(tmp_path, '"0123"')
    assert result.returncode == 0, result.stderr
    assert "deer-flow-backend:0123" in result.stdout


def test_numeric_per_image_tag_as_string_renders() -> None:
    images = _images("image.gatewayTag=20261118", set_flag="--set-string")
    assert images["gateway"] == "registry.example.com/team/deer-flow-backend:20261118"
    assert images["frontend"].endswith(":v1.0.0")
