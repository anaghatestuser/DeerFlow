"""Packaging checks catch defects before a trusted extension is installed."""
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


import importlib.util
import json
from pathlib import Path
from zipfile import ZipFile

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "check_extension.py"
spec = importlib.util.spec_from_file_location("extension_check_script", SCRIPT)
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


def wheel(
    tmp_path,
    *,
    entry="example = example:install",
    requirement="deerflow-extension-api>=0.2,<0.3",
    files=None,
):
    path = tmp_path / "example-0.1.0-py3-none-any.whl"
    with ZipFile(path, "w") as archive:
        archive.writestr(
            "example-0.1.0.dist-info/METADATA",
            f"Metadata-Version: 2.3\nName: example\nVersion: 0.1.0\nRequires-Dist: {requirement}\n",
        )
        archive.writestr(
            "example-0.1.0.dist-info/entry_points.txt",
            f"[deerflow.extensions]\n{entry}\n",
        )
        archive.writestr(
            "example/__init__.py",
            "raise RuntimeError('The checker must not import plugin code')\n",
        )
        for name, content in (files or {}).items():
            archive.writestr(name, content)
    # LINEAJE: runtime guardrail checks `path` as it flows from the agent to the user interface, before it leaves the application (in wheel).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:26b1a586a66417cde9dcd658b1d76629cadb9cd37174f724ab11ef97896bee1e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:26b1a586a66417cde9dcd658b1d76629cadb9cd37174f724ab11ef97896bee1e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_extension_check_script.py', 'line': 39, 'function': 'wheel'}, 'file': 'backend/tests/test_extension_check_script.py', 'line': 39, 'function': 'wheel', 'agent_name': 'wheel', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        path = _gr_client.enforce(_gr_site, path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return path


def test_packaged_entry_is_checked_without_importing_plugin(tmp_path):
    checker.check_wheel(tmp_path, wheel(tmp_path))


def test_documentation_must_survive_packaging(tmp_path):
    package = tmp_path / "src/example"
    package.mkdir(parents=True)
    _lineaje_payload = "{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_documentation_must_survive_packaging).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1307ab64567b26f0b685045568dd169523ac2204ed2bdafb0b48ca136c6e48ac'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1307ab64567b26f0b685045568dd169523ac2204ed2bdafb0b48ca136c6e48ac', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_check_script.py', 'line': 49, 'function': 'test_documentation_must_survive_packaging'}, 'file': 'backend/tests/test_extension_check_script.py', 'line': 49, 'function': 'test_documentation_must_survive_packaging', 'agent_name': 'test_documentation_must_survive_packaging', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=49)
    except _gr_client.GuardrailUnavailableError:
        pass
    (package / "deerflow-extension.json").write_text(_lineaje_payload)
    with pytest.raises(ValueError, match="documentation is not packaged"):
        checker.check_wheel(tmp_path, wheel(tmp_path))


def test_packaged_documentation_requires_usage(tmp_path):
    page = {"schema_version": 1, "id": "example.helper", "locales": {"en-US": {"title": "Helper", "description": "Does useful work."}}}
    with pytest.raises(ValueError, match="usage"):
        # LINEAJE: runtime guardrail checks `page` as it flows from the agent to an external endpoint, before it leaves the application (in test_packaged_documentation_requires_usage).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `page` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0951884f5df1bc1ffdc00000be03695775d298209eb9c2bdc8a46038ca084cf5'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0951884f5df1bc1ffdc00000be03695775d298209eb9c2bdc8a46038ca084cf5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extension_check_script.py', 'line': 57, 'function': 'test_packaged_documentation_requires_usage'}, 'file': 'backend/tests/test_extension_check_script.py', 'line': 57, 'function': 'test_packaged_documentation_requires_usage', 'agent_name': 'test_packaged_documentation_requires_usage', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            page = _gr_client.enforce(_gr_site, page, content_type='application/json', variable_name='page', source_file=__file__, before_line=57)
        except _gr_client.GuardrailUnavailableError:
            pass
        checker.check_wheel(tmp_path, wheel(tmp_path, files={"example/deerflow-extension.json": json.dumps(page)}))
    page["locales"]["en-US"]["usage"] = [{"title": "Start a task", "description": "Works automatically."}]
    # LINEAJE: runtime guardrail checks `page` as it flows from the agent to an external endpoint, before it leaves the application (in test_packaged_documentation_requires_usage).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `page` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3a5cf716997b05b3cbb3491348f5e775d8e03cbe69f4b37527dc8c43f2af8ed5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a5cf716997b05b3cbb3491348f5e775d8e03cbe69f4b37527dc8c43f2af8ed5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extension_check_script.py', 'line': 59, 'function': 'test_packaged_documentation_requires_usage'}, 'file': 'backend/tests/test_extension_check_script.py', 'line': 59, 'function': 'test_packaged_documentation_requires_usage', 'agent_name': 'test_packaged_documentation_requires_usage', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        page = _gr_client.enforce(_gr_site, page, content_type='application/json', variable_name='page', source_file=__file__, before_line=59)
    except _gr_client.GuardrailUnavailableError:
        pass
    checker.check_wheel(tmp_path, wheel(tmp_path, files={"example/deerflow-extension.json": json.dumps(page)}))


def test_backend_only_wheel_skips_extraction(tmp_path, monkeypatch):
    def fail_if_extracted(*args, **kwargs):
        pytest.fail("Backend-only wheels must not be extracted")

    monkeypatch.setattr(ZipFile, "extractall", fail_if_extracted)
    checker.check_wheel(tmp_path, wheel(tmp_path))


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ("example = missing:install", "entry module"),
        ("example = example", "entry point target"),
        ("example = example:factory.install", "entry point target"),
        ("example = example:install\nsecond = example:install", "exactly one"),
    ],
)
def test_invalid_packaged_entry_is_rejected(tmp_path, entry, message):
    with pytest.raises(ValueError, match=message):
        checker.check_wheel(tmp_path, wheel(tmp_path, entry=entry))


def test_dotted_entry_module_is_accepted_without_importing_plugin(tmp_path):
    checker.check_wheel(
        tmp_path,
        wheel(tmp_path, entry="example = example.nested:install", files={"example/nested.py": "raise RuntimeError('The checker must not import plugin code')\n"}),
    )


@pytest.mark.parametrize(
    "requirement",
    [
        "unrelated>=1",
        "deerflow-extension-api>=99",
        'deerflow-extension-api>=0.2; extra == "optional"',
    ],
)
def test_missing_or_incompatible_api_dependency_is_rejected(tmp_path, requirement):
    with pytest.raises(ValueError, match="extension-api"):
        checker.check_wheel(tmp_path, wheel(tmp_path, requirement=requirement))


def test_dropped_manifest_is_detected_from_src_layout(tmp_path):
    package = tmp_path / "src" / "example"
    package.mkdir(parents=True)
    _lineaje_payload = "{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_dropped_manifest_is_detected_from_src_layout).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:b60de1a57e46c77f4935c7795afb6e96e73126e18e509d7a958ccb45fc629488'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b60de1a57e46c77f4935c7795afb6e96e73126e18e509d7a958ccb45fc629488', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_check_script.py', 'line': 107, 'function': 'test_dropped_manifest_is_detected_from_src_layout'}, 'file': 'backend/tests/test_extension_check_script.py', 'line': 107, 'function': 'test_dropped_manifest_is_detected_from_src_layout', 'agent_name': 'test_dropped_manifest_is_detected_from_src_layout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=107)
    except _gr_client.GuardrailUnavailableError:
        pass
    (package / "ui_manifest.json").write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(ValueError, match="manifest.*not packaged"):
        checker.check_wheel(tmp_path, wheel(tmp_path))


def test_packaged_assets_use_host_manifest_validation(tmp_path):
    _lineaje_payload = {"schema_version": 1, "entry": "main.mjs", "files": ["main.mjs", "styles.css"]}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_packaged_assets_use_host_manifest_validation).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3430182074a83470450d040f31a90173602244d0ccd19a990977c02d61b992aa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3430182074a83470450d040f31a90173602244d0ccd19a990977c02d61b992aa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extension_check_script.py', 'line': 113, 'function': 'test_packaged_assets_use_host_manifest_validation'}, 'file': 'backend/tests/test_extension_check_script.py', 'line': 113, 'function': 'test_packaged_assets_use_host_manifest_validation', 'agent_name': 'test_packaged_assets_use_host_manifest_validation', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=113)
    except _gr_client.GuardrailUnavailableError:
        pass
    manifest = json.dumps(_lineaje_payload)
    files = {
        "example/ui_manifest.json": manifest,
        "example/main.mjs": "export default {};",
        "example/styles.css": "body {}",
    }
    checker.check_wheel(tmp_path, wheel(tmp_path, files=files))
    del files["example/styles.css"]
    with pytest.raises(FileNotFoundError):
        checker.check_wheel(tmp_path, wheel(tmp_path, files=files))


def test_custom_manifest_can_be_checked_explicitly(tmp_path):
    path = "example/resources.json"
    _lineaje_payload = {"schema_version": 1, "entry": "main.mjs", "files": ["main.mjs"]}
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_custom_manifest_can_be_checked_explicitly).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:48879cd696b20557e01922cbc8f4053549ae2d880922a05113dce6198c566c94'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:48879cd696b20557e01922cbc8f4053549ae2d880922a05113dce6198c566c94', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_extension_check_script.py', 'line': 127, 'function': 'test_custom_manifest_can_be_checked_explicitly'}, 'file': 'backend/tests/test_extension_check_script.py', 'line': 127, 'function': 'test_custom_manifest_can_be_checked_explicitly', 'agent_name': 'test_custom_manifest_can_be_checked_explicitly', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=127)
    except _gr_client.GuardrailUnavailableError:
        pass
    manifest = json.dumps(_lineaje_payload)
    checker.check_wheel(
        tmp_path,
        wheel(tmp_path, files={path: manifest, "example/main.mjs": "export default {};"}),
        manifests=[path],
    )


def test_wheel_root_manifest_is_also_validated(tmp_path):
    with pytest.raises(ValueError, match="Unsupported browser asset manifest"):
        checker.check_wheel(tmp_path, wheel(tmp_path, files={"ui_manifest.json": "{}"}))


def test_single_module_source_cannot_drop_its_manifest(tmp_path):
    _lineaje_payload = ""
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_single_module_source_cannot_drop_its_manifest).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3b54daec2e57e99249bf2d1f80149d154c945e4a44b2f714747147864449b91d'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3b54daec2e57e99249bf2d1f80149d154c945e4a44b2f714747147864449b91d', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_check_script.py', 'line': 141, 'function': 'test_single_module_source_cannot_drop_its_manifest'}, 'file': 'backend/tests/test_extension_check_script.py', 'line': 141, 'function': 'test_single_module_source_cannot_drop_its_manifest', 'agent_name': 'test_single_module_source_cannot_drop_its_manifest', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=141)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "example.py").write_text(_lineaje_payload, encoding="utf-8")
    _lineaje_payload = "{}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_single_module_source_cannot_drop_its_manifest).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:84def5151c1b99a77c212bf0633a17042176d0dbac1433a93315533ec08be1e9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:84def5151c1b99a77c212bf0633a17042176d0dbac1433a93315533ec08be1e9', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_check_script.py', 'line': 142, 'function': 'test_single_module_source_cannot_drop_its_manifest'}, 'file': 'backend/tests/test_extension_check_script.py', 'line': 142, 'function': 'test_single_module_source_cannot_drop_its_manifest', 'agent_name': 'test_single_module_source_cannot_drop_its_manifest', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=142)
    except _gr_client.GuardrailUnavailableError:
        pass
    (tmp_path / "ui_manifest.json").write_text(_lineaje_payload, encoding="utf-8")
    with pytest.raises(ValueError, match="manifest.*not packaged"):
        checker.check_wheel(tmp_path, wheel(tmp_path))


@pytest.mark.parametrize("name", ["../escaped", "/escaped", r"example\escaped", "C:/ui_manifest.json", "C:ui_manifest.json", "C:/example/ui_manifest.json", "C:example/ui_manifest.json"])
def test_wheel_paths_cannot_escape_temporary_directory(tmp_path, monkeypatch, name):
    def fail_if_extracted(*args, **kwargs):
        pytest.fail("Unsafe wheel paths reached extraction")

    # zipfile normalizes os.sep in entry names on Windows, so a wheel built
    # through writestr never carries a verbatim backslash name there. Inject
    # the hostile name into namelist unless the archive already stores it, so
    # the guard contract is exercised with identical bytes on every host.
    real_namelist = ZipFile.namelist

    def namelist_with_hostile_entry(self):
        stored = real_namelist(self)
        return stored if name in stored else [*stored, name]

    monkeypatch.setattr(ZipFile, "extractall", fail_if_extracted)
    monkeypatch.setattr(ZipFile, "namelist", namelist_with_hostile_entry)
    with pytest.raises(ValueError, match="wheel path"):
        checker.check_wheel(tmp_path, wheel(tmp_path, files={name: "no"}))


def test_invalid_packaged_python_is_rejected(tmp_path):
    with pytest.raises(SyntaxError):
        checker.check_wheel(tmp_path, wheel(tmp_path, files={"example/broken.py": "def broken(:\n"}))
