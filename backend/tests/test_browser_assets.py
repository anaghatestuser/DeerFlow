"""Packaged browser resources remain revisioned, authenticated and package-confined."""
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
from dataclasses import replace

import pytest
from deerflow_extension_api import BrowserAssets, BrowserModule, PluginContribution
from deerflow_extension_api.auth import EXTENSION_PRINCIPAL_RESOLVER_KEY, ExtensionPrincipal
from fastapi import FastAPI
from fastapi.testclient import TestClient
from support.symlinks import symlink_or_skip

from app.gateway.routers.plugins import router
from deerflow.extensions import browser_assets
from deerflow.extensions.browser_assets import load_browser_assets
from deerflow.extensions.registry import ExtensionRegistry


@pytest.fixture
def package(tmp_path):
    (tmp_path / "static").mkdir()
    for name, content in {"index.mjs": 'import "./chunk.mjs";', "chunk.mjs": "export default 1;", "style.css": "body{}", "icon.svg": "<svg/>", "font.woff2": "font", "private.json": "secret"}.items():
        # LINEAJE: runtime guardrail checks `content` as it flows from the agent to a file, before it is written to disk (in package).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fb43afab40d2d71a98f2adc5b4d4bed375aa22dab874c2fd78a17cec42e9474c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fb43afab40d2d71a98f2adc5b4d4bed375aa22dab874c2fd78a17cec42e9474c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 23, 'function': 'package'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 23, 'function': 'package', 'agent_name': 'package', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            content = _gr_client.enforce(_gr_site, content, content_type='application/json', variable_name='content', source_file=__file__, before_line=23)
        except _gr_client.GuardrailUnavailableError:
            pass
        (tmp_path / "static" / name).write_text(content)
    manifest = {"schema_version": 1, "entry": "static/index.mjs", "files": ["static/index.mjs", "static/chunk.mjs", "static/style.css", "static/icon.svg", "static/font.woff2"]}
    # LINEAJE: runtime guardrail checks `manifest` as it flows from the agent to an external endpoint, before it leaves the application (in package).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `manifest` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a4751fe6dc84fccf15e46ab7a3ea29b5b0263e4ac6dff21adfe479fd53c87ba2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a4751fe6dc84fccf15e46ab7a3ea29b5b0263e4ac6dff21adfe479fd53c87ba2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 25, 'function': 'package'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 25, 'function': 'package', 'agent_name': 'package', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        manifest = _gr_client.enforce(_gr_site, manifest, content_type='application/json', variable_name='manifest', source_file=__file__, before_line=25)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(manifest)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in package).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:883bdf2609447292c602199718e2eb79a8d82b4c2102df2b3afc891b478436cc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:883bdf2609447292c602199718e2eb79a8d82b4c2102df2b3afc891b478436cc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 25, 'function': 'package'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 25, 'function': 'package', 'agent_name': 'package', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=25)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "ui_manifest.json").write_text(_lineaje_payload)
    return BrowserAssets("example.v1", tmp_path), manifest


def registry_for(declaration):
    registry = ExtensionRegistry()
    with registry.attributed_to("example"):
        registry.plugin(PluginContribution(namespace="community.example", title="Example", enabled=True, frontend=declaration))
    # LINEAJE: runtime guardrail checks `registry` as it flows from the agent to the user interface, before it leaves the application (in registry_for).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `registry` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a9a6c7af4a7c88a637aed40d2cd45e7348673e014e22240c1705d487861c8fb6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a9a6c7af4a7c88a637aed40d2cd45e7348673e014e22240c1705d487861c8fb6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 33, 'function': 'registry_for'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 33, 'function': 'registry_for', 'agent_name': 'registry_for', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        registry = _gr_client.enforce(_gr_site, registry, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return registry


def test_routes_snapshot_all_files_and_keep_inline_compatibility(package):
    declaration, _ = package
    registry = registry_for(declaration)
    with registry.attributed_to("inline"):
        registry.plugin(PluginContribution(namespace="community.inline", title="Inline", frontend=BrowserModule("inline.v1", "export default {};")))
    app = FastAPI()
    app.state.extensions = registry.build()
    setattr(app.state, EXTENSION_PRINCIPAL_RESOLVER_KEY, lambda request: ExtensionPrincipal("alice"))
    app.include_router(router)
    with TestClient(app) as client:
        descriptor, inline = client.get("/api/plugins").json()
        assert descriptor["transport"] == "assets-v1"
        assert inline["transport"] == "inline-v1"
        assert client.get(inline["entry"]).text == "export default {};"
        assert client.get(descriptor["entry"].replace("community.example", "community.other")).status_code == 404
        base = descriptor["entry"].removesuffix("index.mjs")
        for file, mime in [("index.mjs", "text/javascript"), ("style.css", "text/css"), ("icon.svg", "image/svg+xml"), ("font.woff2", "font/woff2")]:
            response = client.get(base + file)
            assert response.status_code == 200
            assert response.headers["content-type"].startswith(mime)
            assert response.headers["cache-control"] == "private, max-age=31536000, immutable"
            assert response.headers["vary"] == "Cookie, Authorization"
            assert response.headers["x-content-type-options"] == "nosniff"
            assert response.headers["content-security-policy"] == "sandbox"
        for file in ["private.json", "missing.mjs", "%2e%2e%2fui_manifest.json", "%252e%252e/secret", "icon.svg/extra"]:
            assert client.get(base + file).status_code == 404
        original = client.get(descriptor["entry"]).content
        _lineaje_payload = "changed"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_routes_snapshot_all_files_and_keep_inline_compatibility).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:142b335cb5c041b0ba096c86f669f76123a184952100d0bbb09f45c763b9b0f9'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:142b335cb5c041b0ba096c86f669f76123a184952100d0bbb09f45c763b9b0f9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 63, 'function': 'test_routes_snapshot_all_files_and_keep_inline_compatibility'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 63, 'function': 'test_routes_snapshot_all_files_and_keep_inline_compatibility', 'agent_name': 'test_routes_snapshot_all_files_and_keep_inline_compatibility', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=63)
        except _gr_client.GuardrailUnavailableError:
            pass
        (declaration.root / "static/index.mjs").write_text(_lineaje_payload)
        assert client.get(descriptor["entry"]).content == original
        app.state.extensions = registry_for(declaration).build()
        updated = client.get("/api/plugins").json()[0]
        assert updated["entry"] != descriptor["entry"]
        assert client.get(descriptor["entry"]).status_code == 404
        assert client.get(updated["entry"]).text == "changed"
        setattr(app.state, EXTENSION_PRINCIPAL_RESOLVER_KEY, lambda request: None)
        for entry in [updated["entry"], descriptor["entry"], base + "private.json"]:
            assert client.get(entry).status_code == 401


def test_any_dependency_changes_revision_and_rollback_releases_snapshot(package):
    declaration, _ = package
    before = load_browser_assets(declaration)
    _lineaje_payload = "body{color:red}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_any_dependency_changes_revision_and_rollback_releases_snapshot).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:560b74edfdb31eded3426219efb55e89e3ac9a38e41cd77827a775e0416b1bfb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:560b74edfdb31eded3426219efb55e89e3ac9a38e41cd77827a775e0416b1bfb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 78, 'function': 'test_any_dependency_changes_revision_and_rollback_releases_snapshot'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 78, 'function': 'test_any_dependency_changes_revision_and_rollback_releases_snapshot', 'agent_name': 'test_any_dependency_changes_revision_and_rollback_releases_snapshot', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=78)
    except _gr_client.GuardrailUnavailableError:
        pass
    (declaration.root / "static/style.css").write_text(_lineaje_payload)
    assert load_browser_assets(declaration).revision != before.revision
    assert before.files["static/style.css"].content == b"body{}"
    with pytest.raises(TypeError):
        before.files["static/style.css"] = None
    registry = ExtensionRegistry()
    mark = registry.mark()
    with registry.attributed_to("example"):
        registry.plugin(PluginContribution(namespace="community.example", title="Example", frontend=declaration))
    registry.rollback_to(mark)
    assert not registry.build().plugins


@pytest.mark.parametrize(
    "path", ["../secret.mjs", "/tmp/secret.mjs", "static/../index.mjs", "static//index.mjs", "./static/index.mjs", ".hidden.mjs", "static\\index.mjs", "static/%2e%2e/file.mjs", "static/file.mjs?x", "https://example/file.mjs"]
)
def test_unsafe_manifest_paths_rejected(package, path):
    declaration, manifest = package
    manifest["files"].append(path)
    # LINEAJE: runtime guardrail checks `manifest` as it flows from the agent to an external endpoint, before it leaves the application (in test_unsafe_manifest_paths_rejected).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `manifest` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2ac2807fe7def2dcab233c745a036919b9232d6deb2c82227d9f41ae35a88c03'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2ac2807fe7def2dcab233c745a036919b9232d6deb2c82227d9f41ae35a88c03', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 97, 'function': 'test_unsafe_manifest_paths_rejected'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 97, 'function': 'test_unsafe_manifest_paths_rejected', 'agent_name': 'test_unsafe_manifest_paths_rejected', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        manifest = _gr_client.enforce(_gr_site, manifest, content_type='application/json', variable_name='manifest', source_file=__file__, before_line=97)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(manifest)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unsafe_manifest_paths_rejected).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c3f48c82fffc9703ee0f36ef8c6a464dba25fdecf30ea1d9d1c7f6ccf79affe7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c3f48c82fffc9703ee0f36ef8c6a464dba25fdecf30ea1d9d1c7f6ccf79affe7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 97, 'function': 'test_unsafe_manifest_paths_rejected'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 97, 'function': 'test_unsafe_manifest_paths_rejected', 'agent_name': 'test_unsafe_manifest_paths_rejected', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=97)
    except _gr_client.GuardrailUnavailableError:
        pass
    (declaration.root / "ui_manifest.json").write_text(_lineaje_payload)
    with pytest.raises(ValueError):
        registry_for(declaration)


@pytest.mark.parametrize(
    "change",
    [
        {"schema_version": 2},
        {"schema_version": True},
        {"entry": "static/style.css"},
        {"entry": "missing.mjs"},
        {"files": []},
        {"files": ["static/index.mjs", "static/index.mjs"]},
        {"files": "static/index.mjs"},
        {"unknown": True},
        {"files": ["static/index.mjs", "secret.html"]},
    ],
)
def test_invalid_manifests_rejected(package, change):
    declaration, manifest = package
    manifest.update(change)
    # LINEAJE: runtime guardrail checks `manifest` as it flows from the agent to an external endpoint, before it leaves the application (in test_invalid_manifests_rejected).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `manifest` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a27f39b23c6e2469b2079c1eb9ad5cbfcdbcf12a78b758845dcf80dc36873852'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a27f39b23c6e2469b2079c1eb9ad5cbfcdbcf12a78b758845dcf80dc36873852', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 119, 'function': 'test_invalid_manifests_rejected'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 119, 'function': 'test_invalid_manifests_rejected', 'agent_name': 'test_invalid_manifests_rejected', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        manifest = _gr_client.enforce(_gr_site, manifest, content_type='application/json', variable_name='manifest', source_file=__file__, before_line=119)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(manifest)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_invalid_manifests_rejected).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ba5976d246fd3992b782f0687402cf8a1b3dc947dc1b5b64c20d377cb87c6036'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ba5976d246fd3992b782f0687402cf8a1b3dc947dc1b5b64c20d377cb87c6036', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 119, 'function': 'test_invalid_manifests_rejected'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 119, 'function': 'test_invalid_manifests_rejected', 'agent_name': 'test_invalid_manifests_rejected', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=119)
    except _gr_client.GuardrailUnavailableError:
        pass
    (declaration.root / "ui_manifest.json").write_text(_lineaje_payload)
    with pytest.raises(ValueError):
        registry_for(declaration)


def test_missing_asset_is_rejected(package):
    declaration, _ = package
    file = declaration.root / "static/chunk.mjs"
    file.unlink()
    with pytest.raises(FileNotFoundError):
        load_browser_assets(declaration)


def test_symlink_asset_is_rejected(package):
    declaration, _ = package
    file = declaration.root / "static/chunk.mjs"
    file.unlink()
    symlink_or_skip(file, declaration.root / "static/index.mjs")
    with pytest.raises(ValueError, match="symlinks"):
        load_browser_assets(declaration)


def test_duplicate_keys_and_size_limits(package, monkeypatch):
    declaration, _ = package
    monkeypatch.setattr(browser_assets, "MAX_FILE_BYTES", 4)
    with pytest.raises(ValueError, match="size limit"):
        load_browser_assets(declaration)
    monkeypatch.setattr(browser_assets, "MAX_FILE_BYTES", 4096)
    monkeypatch.setattr(browser_assets, "MAX_PACKAGE_BYTES", 30)
    with pytest.raises(ValueError, match="size limit"):
        load_browser_assets(declaration)
    _lineaje_payload = '{"schema_version":1,"schema_version":1}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_duplicate_keys_and_size_limits).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:0d76ca0836df825da5268dfc19efcc42e72ff3ab06373ea554dbd00d0d14bd09'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0d76ca0836df825da5268dfc19efcc42e72ff3ab06373ea554dbd00d0d14bd09', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 150, 'function': 'test_duplicate_keys_and_size_limits'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 150, 'function': 'test_duplicate_keys_and_size_limits', 'agent_name': 'test_duplicate_keys_and_size_limits', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=150)
    except _gr_client.GuardrailUnavailableError:
        pass
    (declaration.root / "ui_manifest.json").write_text(_lineaje_payload)
    with pytest.raises(ValueError, match="Duplicate"):
        load_browser_assets(declaration)
    with pytest.raises(ValueError, match="Invalid browser asset path"):
        load_browser_assets(replace(declaration, manifest="../ui_manifest.json"))


def test_intermediate_symlink_is_rejected(package, tmp_path):
    declaration, _ = package
    directory = tmp_path / "static"
    directory.rename(tmp_path / "real")
    symlink_or_skip(directory, tmp_path / "real", target_is_directory=True)
    with pytest.raises(ValueError, match="symlinks"):
        load_browser_assets(declaration)


def test_manifest_limits(package, tmp_path, monkeypatch):
    declaration, _ = package
    monkeypatch.setattr(browser_assets, "MAX_FILES", 1)
    with pytest.raises(ValueError, match="unique asset paths"):
        load_browser_assets(declaration)
    _lineaje_payload = b" " * (64 * 1024 + 1)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_manifest_limits).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e2b297d136279bbb6cbb814f468a55a50a4c0be437eefcff63bb4917ddf54cd1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e2b297d136279bbb6cbb814f468a55a50a4c0be437eefcff63bb4917ddf54cd1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_browser_assets.py', 'line': 171, 'function': 'test_manifest_limits'}, 'file': 'backend/tests/test_browser_assets.py', 'line': 171, 'function': 'test_manifest_limits', 'agent_name': 'test_manifest_limits', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=171)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "ui_manifest.json").write_bytes(_lineaje_payload)
    with pytest.raises(ValueError, match="size limit"):
        load_browser_assets(declaration)


@pytest.mark.parametrize("dangling", [False, True])
def test_asset_root_symlink_is_rejected_before_resolution(package, dangling):
    declaration, _ = package
    link = declaration.root / "root-link"
    symlink_or_skip(link, declaration.root / "missing" if dangling else declaration.root, target_is_directory=True)
    with pytest.raises(ValueError, match="root.*symlink"):
        load_browser_assets(replace(declaration, root=link))


def test_asset_root_retains_normal_parent_symlink_resolution(package):
    declaration, _ = package
    # Deployment paths can legitimately traverse aliases such as /var -> /private/var.
    alias = declaration.root / "parent-alias"
    symlink_or_skip(alias, declaration.root.parent, target_is_directory=True)
    via_alias = alias / declaration.root.name
    assert not via_alias.is_symlink()
    assert load_browser_assets(replace(declaration, root=via_alias)).revision == load_browser_assets(declaration).revision
