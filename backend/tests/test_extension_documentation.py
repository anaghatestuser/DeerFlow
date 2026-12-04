"""Package-owned copy survives backend-only discovery without importing disabled code."""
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


import copy
import json
import runpy
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from deerflow_extension_api.auth import EXTENSION_PRINCIPAL_RESOLVER_KEY, ExtensionPrincipal
from deerflow_extension_api.plugins import PluginContribution
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.gateway.routers.plugins import router
from deerflow.extensions.documentation import CATEGORIES, FILENAME, ICONS, validate_documentation
from deerflow.extensions.loader import ExtensionSpec, load_extensions
from extension_test_fixtures import demo_extensions

SOURCE = "extension_test_fixtures.demo_extensions:install_ok"
PAGE = {
    "schema_version": 1,
    "id": "example.background",
    "locales": {"en-US": {"title": "Background helper", "description": "Keeps tool statistics.", "usage": [{"title": "Run a task", "description": "Statistics are collected automatically."}]}},
}


@pytest.fixture
def package(tmp_path, monkeypatch):
    monkeypatch.setattr(demo_extensions, "__file__", str(tmp_path / "__init__.py"))
    path = tmp_path / FILENAME
    _lineaje_payload = json.dumps(PAGE)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in package).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:511dd2ca9df90b58ccf516f209d14bed6a61f5a2ec494d762217c13a5c267c60'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:511dd2ca9df90b58ccf516f209d14bed6a61f5a2ec494d762217c13a5c267c60', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 33, 'function': 'package'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 33, 'function': 'package', 'agent_name': 'package', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=33)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in package).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:044a8b5f8911a0313a3c75750e178083c3c4bf8aafff9f13f1f228299f4cda40'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:044a8b5f8911a0313a3c75750e178083c3c4bf8aafff9f13f1f228299f4cda40', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 34, 'function': 'package'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 34, 'function': 'package', 'agent_name': 'package', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return path


def test_requirements_are_optional_and_empty_requirements_are_omitted():
    assert "requirements" not in validate_documentation(PAGE)["locales"]["en-US"]
    value = copy.deepcopy(PAGE)
    value["locales"]["en-US"]["requirements"] = []
    assert "requirements" not in validate_documentation(value)["locales"]["en-US"]


@pytest.mark.parametrize("field", ["title", "description", "usage"])
def test_new_documentation_requires_meaningful_copy(field):
    value = copy.deepcopy(PAGE)
    del value["locales"]["en-US"][field]
    with pytest.raises(ValueError):
        validate_documentation(value)


@pytest.mark.parametrize("url", ["javascript:alert(1)", "http://example.org", "https://secret@example.org", "https://example.org:bad/docs", "https://example.org:65536/docs", "https://["])
def test_documentation_links_are_public_https(url):
    with pytest.raises(ValueError):
        validate_documentation({**PAGE, "docs_url": url})


def test_category_and_icon_are_optional_and_allowlisted():
    validated = validate_documentation(PAGE)
    assert "category" not in validated
    assert "icon" not in validated
    with_meta = validate_documentation({**PAGE, "category": CATEGORIES[0], "icon": ICONS[0]})
    assert with_meta["category"] == CATEGORIES[0]
    assert with_meta["icon"] == ICONS[0]
    for bad in ("", "   ", "unknown", 123, None, ["workspace"], "a" * 65):
        with pytest.raises(ValueError):
            validate_documentation({**PAGE, "category": bad})
        with pytest.raises(ValueError):
            validate_documentation({**PAGE, "icon": bad})


def test_runtime_loader_omits_unrecognized_future_category_and_icon(package):
    future_doc = {**PAGE, "category": "future-domain", "icon": "future-icon"}
    # LINEAJE: runtime guardrail checks `future_doc` as it flows from the agent to an external endpoint, before it leaves the application (in test_runtime_loader_omits_unrecognized_future_category_and_icon).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `future_doc` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8948db7c38a25646b7abcfb42582790a19e76f0e35a2f8f242862857e5f54064'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8948db7c38a25646b7abcfb42582790a19e76f0e35a2f8f242862857e5f54064', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 74, 'function': 'test_runtime_loader_omits_unrecognized_future_category_and_icon'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 74, 'function': 'test_runtime_loader_omits_unrecognized_future_category_and_icon', 'agent_name': 'test_runtime_loader_omits_unrecognized_future_category_and_icon', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        future_doc = _gr_client.enforce(_gr_site, future_doc, content_type='application/json', variable_name='future_doc', source_file=__file__, before_line=74)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(future_doc)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_runtime_loader_omits_unrecognized_future_category_and_icon).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ff3caea2c2ed285d7a1673e4186f78abb96f71df323283ce073e8d4fc28c538f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ff3caea2c2ed285d7a1673e4186f78abb96f71df323283ce073e8d4fc28c538f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 74, 'function': 'test_runtime_loader_omits_unrecognized_future_category_and_icon'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 74, 'function': 'test_runtime_loader_omits_unrecognized_future_category_and_icon', 'agent_name': 'test_runtime_loader_omits_unrecognized_future_category_and_icon', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=74)
    except _gr_client.GuardrailUnavailableError:
        pass
    package.write_text(_lineaje_payload)
    loaded, diagnostics = load_extensions([ExtensionSpec(use=SOURCE)])
    assert diagnostics == []
    assert loaded.documentation == ((SOURCE, PAGE),)

    # Malformed types still fail runtime validation rather than sneaking through.
    _lineaje_payload = json.dumps({**PAGE, "category": 123})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_runtime_loader_omits_unrecognized_future_category_and_icon).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:36ae4a1f1322b9596b9d398a450d492dae6901bbea48212734a28f890db99f37'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:36ae4a1f1322b9596b9d398a450d492dae6901bbea48212734a28f890db99f37', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 80, 'function': 'test_runtime_loader_omits_unrecognized_future_category_and_icon'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 80, 'function': 'test_runtime_loader_omits_unrecognized_future_category_and_icon', 'agent_name': 'test_runtime_loader_omits_unrecognized_future_category_and_icon', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=80)
    except _gr_client.GuardrailUnavailableError:
        pass
    package.write_text(_lineaje_payload)
    loaded, diagnostics = load_extensions([ExtensionSpec(use=SOURCE)])
    assert loaded.documentation == ()
    assert [(item.level, item.source, item.message) for item in diagnostics] == [("warning", SOURCE, "Extension documentation is invalid.")]


def test_loader_projects_only_public_documentation(package):
    value = copy.deepcopy(PAGE)
    value["private_config"] = {"key": "synthetic-secret"}
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in test_loader_projects_only_public_documentation).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:355aba2265ead8f77a99a613891d10737ef4f9cdf0c31fcd7a4a141b363e67b4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:355aba2265ead8f77a99a613891d10737ef4f9cdf0c31fcd7a4a141b363e67b4', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 89, 'function': 'test_loader_projects_only_public_documentation'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 89, 'function': 'test_loader_projects_only_public_documentation', 'agent_name': 'test_loader_projects_only_public_documentation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=89)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(value)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_loader_projects_only_public_documentation).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fd28902668c032a7476be8f0f74802f8337445c11b103c29ca92e3046311cbbb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fd28902668c032a7476be8f0f74802f8337445c11b103c29ca92e3046311cbbb', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 89, 'function': 'test_loader_projects_only_public_documentation'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 89, 'function': 'test_loader_projects_only_public_documentation', 'agent_name': 'test_loader_projects_only_public_documentation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=89)
    except _gr_client.GuardrailUnavailableError:
        pass
    package.write_text(_lineaje_payload)
    loaded, diagnostics = load_extensions([ExtensionSpec(use=SOURCE, config={"token": "private"})])
    assert diagnostics == []
    assert loaded.documentation == ((SOURCE, PAGE),)
    # Reads use the loaded snapshot, not mutable files or config on request threads.
    package.unlink()
    app = FastAPI()
    app.state.extensions = loaded
    setattr(app.state, EXTENSION_PRINCIPAL_RESOLVER_KEY, lambda request: ExtensionPrincipal("viewer"))
    app.include_router(router)
    with TestClient(app) as client:
        response = client.get("/api/plugins")
        assert response.status_code == 200
        assert response.headers["cache-control"] == "private, no-store"
        (entry,) = response.json()
        assert entry["namespace"] == PAGE["id"]
        assert entry["documentation"] == PAGE
        assert entry["runtime_only"] is True
        assert entry["module"] is None
        assert entry["settings"] == {"enabled": True}
        assert "private" not in response.text


@pytest.mark.parametrize(
    "tags,expected",
    [
        (["zh-CN", "en"], "English"),
        (["zh-CN", "en-us"], "English"),
        (["zh-CN", "en-GB"], "English"),
        (["zh-CN", "en", "en-us"], "US English"),
        (["zh-CN", "fr"], "中文"),
    ],
)
def test_backend_only_discovery_prefers_english_language_variants(package, tags, expected):
    page = copy.deepcopy(PAGE)
    page["locales"] = {}
    titles = {"zh-CN": "中文", "fr": "Français"}
    if len(tags) == 3:
        titles["en-us"] = "US English"
    for tag in tags:
        localized = copy.deepcopy(PAGE["locales"]["en-US"])
        localized["title"] = titles.get(tag, "English")
        page["locales"][tag] = localized
    # LINEAJE: runtime guardrail checks `page` as it flows from the agent to an external endpoint, before it leaves the application (in test_backend_only_discovery_prefers_english_language_variants).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `page` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5751c7bd99449e9caddfdebb86cead1258a2edfcb866370839c3e32f4c87fbd8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5751c7bd99449e9caddfdebb86cead1258a2edfcb866370839c3e32f4c87fbd8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 132, 'function': 'test_backend_only_discovery_prefers_english_language_variants'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 132, 'function': 'test_backend_only_discovery_prefers_english_language_variants', 'agent_name': 'test_backend_only_discovery_prefers_english_language_variants', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        page = _gr_client.enforce(_gr_site, page, content_type='application/json', variable_name='page', source_file=__file__, before_line=132)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(page)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_backend_only_discovery_prefers_english_language_variants).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7dc57736c7068d51c4f2a29bdc7e083327ab5d0f13438f054493383d3cdd53f0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7dc57736c7068d51c4f2a29bdc7e083327ab5d0f13438f054493383d3cdd53f0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 132, 'function': 'test_backend_only_discovery_prefers_english_language_variants'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 132, 'function': 'test_backend_only_discovery_prefers_english_language_variants', 'agent_name': 'test_backend_only_discovery_prefers_english_language_variants', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=132)
    except _gr_client.GuardrailUnavailableError:
        pass
    package.write_text(_lineaje_payload)
    loaded, diagnostics = load_extensions([ExtensionSpec(use=SOURCE)])
    assert not diagnostics
    app = FastAPI()
    app.state.extensions = loaded
    setattr(app.state, EXTENSION_PRINCIPAL_RESOLVER_KEY, lambda request: ExtensionPrincipal("viewer"))
    app.include_router(router)
    with TestClient(app) as client:
        response = client.get("/api/plugins")
    assert response.status_code == 200
    (entry,) = response.json()
    assert entry["title"] == expected
    assert entry["documentation"] == page


def test_bad_documentation_does_not_disable_working_extension(package):
    _lineaje_payload = '{"secret":"synthetic-secret"}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_bad_documentation_does_not_disable_working_extension).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:db3765ff84174f8db6868e8d5430d65ccfecd52a49e7efe6456910665911c8bc'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:db3765ff84174f8db6868e8d5430d65ccfecd52a49e7efe6456910665911c8bc', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 148, 'function': 'test_bad_documentation_does_not_disable_working_extension'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 148, 'function': 'test_bad_documentation_does_not_disable_working_extension', 'agent_name': 'test_bad_documentation_does_not_disable_working_extension', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=148)
    except _gr_client.GuardrailUnavailableError:
        pass
    package.write_text(_lineaje_payload)
    loaded, diagnostics = load_extensions([ExtensionSpec(use=SOURCE)])
    assert loaded.has_middleware_contributors
    assert loaded.documentation == ()
    assert [(item.level, item.source, item.message) for item in diagnostics] == [("warning", SOURCE, "Extension documentation is invalid.")]


@pytest.mark.parametrize("field", ["id", "locale", "title", "description", "usage_title", "usage_description", "requirements", "docs_url"])
@pytest.mark.parametrize("surrogate", ["\ud800", "\udfff"])
def test_unencodable_public_documentation_cannot_break_discovery(package, field, surrogate):
    page = copy.deepcopy(PAGE)
    localized = page["locales"]["en-US"]
    if field == "id":
        page["id"] = surrogate
    elif field == "locale":
        page["locales"] = {surrogate: localized}
    elif field.startswith("usage_"):
        localized["usage"][0][field.removeprefix("usage_")] = surrogate
    elif field == "requirements":
        localized["requirements"] = [surrogate]
    elif field == "docs_url":
        page["docs_url"] = "https://example.org/" + surrogate
    else:
        localized[field] = surrogate
    # LINEAJE: runtime guardrail checks `page` as it flows from the agent to an external endpoint, before it leaves the application (in test_unencodable_public_documentation_cannot_break_discovery).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `page` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e8fbfb0b61a4a4636044f042cb07071fff3148a831da6b656eb6402a1d9925e2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e8fbfb0b61a4a4636044f042cb07071fff3148a831da6b656eb6402a1d9925e2', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 172, 'function': 'test_unencodable_public_documentation_cannot_break_discovery'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 172, 'function': 'test_unencodable_public_documentation_cannot_break_discovery', 'agent_name': 'test_unencodable_public_documentation_cannot_break_discovery', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        page = _gr_client.enforce(_gr_site, page, content_type='application/json', variable_name='page', source_file=__file__, before_line=172)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(page)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unencodable_public_documentation_cannot_break_discovery).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cc2737282783354a8073d5212ccc331cd5920455bd65b3d8476b33ee5db9a1b4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cc2737282783354a8073d5212ccc331cd5920455bd65b3d8476b33ee5db9a1b4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 172, 'function': 'test_unencodable_public_documentation_cannot_break_discovery'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 172, 'function': 'test_unencodable_public_documentation_cannot_break_discovery', 'agent_name': 'test_unencodable_public_documentation_cannot_break_discovery', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=172)
    except _gr_client.GuardrailUnavailableError:
        pass
    package.write_text(_lineaje_payload)
    loaded, diagnostics = load_extensions([ExtensionSpec(use=SOURCE)])
    assert loaded.has_middleware_contributors
    healthy = PluginContribution(namespace="community.bookmarks", title="Bookmarks", enabled=True)
    app = FastAPI()
    app.state.extensions = replace(loaded, plugins=(("healthy:install", healthy),))
    setattr(app.state, EXTENSION_PRINCIPAL_RESOLVER_KEY, lambda request: ExtensionPrincipal("viewer"))
    app.include_router(router)
    with TestClient(app) as client:
        response = client.get("/api/plugins")
    assert response.status_code == 200
    assert [entry["namespace"] for entry in response.json()] == [healthy.namespace]
    assert loaded.documentation == ()
    assert [(item.level, item.source, item.message) for item in diagnostics] == [("warning", SOURCE, "Extension documentation is invalid.")]


def test_unicode_documentation_and_ignored_private_fields_remain_valid():
    page = copy.deepcopy(PAGE)
    page["locales"]["en-US"]["title"] = "指南 🦌"
    page["docs_url"] = "https://example.org:8443/docs"
    expected = copy.deepcopy(page)
    page["private_config"] = {"ignored": "\ud800"}
    assert validate_documentation(page) == expected


def test_missing_documentation_keeps_legacy_behavior(package):
    package.unlink()
    loaded, diagnostics = load_extensions([ExtensionSpec(use=SOURCE)])
    assert loaded.has_middleware_contributors
    assert not loaded.documentation and not diagnostics


def test_disabled_or_failed_install_cannot_publish_documentation(package):
    for spec in [ExtensionSpec(use=SOURCE, enabled=False), ExtensionSpec(use=SOURCE.replace("install_ok", "install_partial_then_raise"))]:
        loaded, _ = load_extensions([spec])
        assert not loaded.documentation
        assert not loaded.has_middleware_contributors


def test_bundled_documentation_snapshot_is_current():
    root = Path(__file__).resolve().parents[2]
    script = runpy.run_path(str(root / "scripts/sync_extension_documentation.py"))
    assert script["DESTINATION"].read_text(encoding="utf-8") == script["render"]()
    pages = json.loads(script["render"]())
    assert len(pages) == 19
    assert pages["deerflow-extension-office-preview"]["id"] == "office-preview"
    assert all(page.get("category") in CATEGORIES and page.get("icon") in ICONS for page in pages.values())


@pytest.mark.parametrize("collision", [False, True])
def test_plugin_discovery_fences_documentation_identity(collision):
    plugin = PluginContribution(namespace="example.background", title="Plugin", description="Plugin copy")
    page = copy.deepcopy(PAGE)
    page["id"] = plugin.namespace if collision else "another.plugin"
    source = "backend.only:install" if collision else SOURCE
    app = FastAPI()
    app.state.extensions = SimpleNamespace(plugins=((SOURCE, plugin),), documentation=((source, page),))
    setattr(app.state, EXTENSION_PRINCIPAL_RESOLVER_KEY, lambda request: ExtensionPrincipal("viewer"))
    app.include_router(router)
    with TestClient(app) as client:
        response = client.get("/api/plugins")
    assert response.status_code == 200
    (entry,) = response.json()
    assert entry["namespace"] == plugin.namespace
    assert entry["documentation"] is None


def test_bundled_generator_rejects_missing_language_and_shared_size_limit(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[2]
    script = runpy.run_path(str(root / "scripts/sync_extension_documentation.py"))
    namespace = script["render"].__globals__
    monkeypatch.setitem(namespace, "ROOT", tmp_path)
    path = tmp_path / "examples/deerflow-extension-test/package/deerflow-extension.json"
    path.parent.mkdir(parents=True)
    _lineaje_payload = json.dumps(PAGE)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_bundled_generator_rejects_missing_language_and_shared_size_limit).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:94b72278ae26dd921c902da737f7c3b16d18b463f9e251791f8c69dcfc03c8ca'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:94b72278ae26dd921c902da737f7c3b16d18b463f9e251791f8c69dcfc03c8ca', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 246, 'function': 'test_bundled_generator_rejects_missing_language_and_shared_size_limit'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 246, 'function': 'test_bundled_generator_rejects_missing_language_and_shared_size_limit', 'agent_name': 'test_bundled_generator_rejects_missing_language_and_shared_size_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=246)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    with pytest.raises(ValueError, match="English and Chinese"):
        script["render"]()
    value = copy.deepcopy(PAGE)
    value["locales"]["zh"] = copy.deepcopy(value["locales"]["en-US"])
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in test_bundled_generator_rejects_missing_language_and_shared_size_limit).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:6b6ead387176a9e3918281aba3b5d015010ddce55bd19b92e1cecd276e72ae96'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:6b6ead387176a9e3918281aba3b5d015010ddce55bd19b92e1cecd276e72ae96', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 251, 'function': 'test_bundled_generator_rejects_missing_language_and_shared_size_limit'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 251, 'function': 'test_bundled_generator_rejects_missing_language_and_shared_size_limit', 'agent_name': 'test_bundled_generator_rejects_missing_language_and_shared_size_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=251)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(value)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_bundled_generator_rejects_missing_language_and_shared_size_limit).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1a3ff2c7124b15b830a8fd420c201c65e03e1b89f9f6039510f1e8444f175ce0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1a3ff2c7124b15b830a8fd420c201c65e03e1b89f9f6039510f1e8444f175ce0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_documentation.py', 'line': 251, 'function': 'test_bundled_generator_rejects_missing_language_and_shared_size_limit'}, 'file': 'backend/tests/test_extension_documentation.py', 'line': 251, 'function': 'test_bundled_generator_rejects_missing_language_and_shared_size_limit', 'agent_name': 'test_bundled_generator_rejects_missing_language_and_shared_size_limit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=251)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload)
    assert "deerflow-extension-test" in script["render"]()
    monkeypatch.setitem(namespace, "MAX_BYTES", 1)
    with pytest.raises(ValueError, match="too large"):
        script["render"]()
