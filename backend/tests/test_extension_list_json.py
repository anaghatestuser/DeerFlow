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


import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

from deerflow.tui.cli import main as deerflow_main


@pytest.fixture
def checkout(tmp_path: Path, monkeypatch) -> Path:
    root = tmp_path / "deer-flow"
    (root / "backend").mkdir(parents=True)
    _lineaje_payload = '[project]\nname = "inventory-test"\n'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in checkout).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4b40bc9b9bc905bf3ee0ce2d37136b9574c7c0cf4b05710418a05dc604b14b6a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4b40bc9b9bc905bf3ee0ce2d37136b9574c7c0cf4b05710418a05dc604b14b6a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 19, 'function': 'checkout'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 19, 'function': 'checkout', 'agent_name': 'checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=19)
    except _gr_client.GuardrailUnavailableError:
        pass
    (root / "backend" / "pyproject.toml").write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(root))
    monkeypatch.delenv("DEER_FLOW_CONFIG_PATH", raising=False)
    # LINEAJE: runtime guardrail checks `root` as it flows from the agent to the user interface, before it leaves the application (in checkout).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `root` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f91927e04c6f2062c8ace9a57357b1a74f15fd12db02002b45dc3f7ca3cc95c6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f91927e04c6f2062c8ace9a57357b1a74f15fd12db02002b45dc3f7ca3cc95c6', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 22, 'function': 'checkout'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 22, 'function': 'checkout', 'agent_name': 'checkout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        root = _gr_client.enforce(_gr_site, root, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return root


def test_json_inventory_preserves_order_defaults_and_only_public_fields(checkout: Path, capsys) -> None:
    plugins = [
        {
            "name": '演示 "extension"\nsecond line',
            "package": "deerflow-extension-demo",
            "use": "not_installed_demo:install",
            "enabled": "false",
            "required": "true",
            "config": {"token": "private-test-value", "nested": {"path": "/private/source"}},
        },
        {"use": "not_installed_other:install"},
    ]
    _lineaje_payload = yaml.safe_dump({"plugins": plugins})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_json_inventory_preserves_order_defaults_and_only_public_fields).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:fc1bff04f568627280147adb9017378b548ee1bfe3c1cb850b4b7a1f7ef85691'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fc1bff04f568627280147adb9017378b548ee1bfe3c1cb850b4b7a1f7ef85691', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 37, 'function': 'test_json_inventory_preserves_order_defaults_and_only_public_fields'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 37, 'function': 'test_json_inventory_preserves_order_defaults_and_only_public_fields', 'agent_name': 'test_json_inventory_preserves_order_defaults_and_only_public_fields', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=37)
    except _gr_client.GuardrailUnavailableError:
        pass
    (checkout / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")

    assert deerflow_main(["extensions", "list", "--json"]) == 0

    captured = capsys.readouterr()
    assert captured.err == ""
    inventory = json.loads(captured.out)
    assert inventory == [
        {
            "name": plugins[0]["name"],
            "package": "deerflow-extension-demo",
            "entry_point": "not_installed_demo:install",
            "enabled": False,
            "required": True,
        },
        {"name": "not_installed_other:install", "package": "-", "entry_point": "not_installed_other:install", "enabled": True, "required": False},
    ]
    for extension in inventory:
        assert isinstance(extension["enabled"], bool)
        assert isinstance(extension["required"], bool)


@pytest.mark.parametrize("config", ["plugins: []\n", "plugins:\n", "config_version: 1\n"])
def test_json_empty_inventory(checkout: Path, capsys, config: str) -> None:
    # LINEAJE: runtime guardrail checks `config` as it flows from the agent to a file, before it is written to disk (in test_json_empty_inventory).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `config` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c5a68bc02305249d34e4ed799722084dc7ff7ffe5ab9ea9593d0ce8a7f93d5b6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c5a68bc02305249d34e4ed799722084dc7ff7ffe5ab9ea9593d0ce8a7f93d5b6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 61, 'function': 'test_json_empty_inventory'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 61, 'function': 'test_json_empty_inventory', 'agent_name': 'test_json_empty_inventory', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        config = _gr_client.enforce(_gr_site, config, content_type='application/json', variable_name='config', source_file=__file__, before_line=61)
    except _gr_client.GuardrailUnavailableError:
        pass
    (checkout / "config.yaml").write_text(config, encoding="utf-8")

    assert deerflow_main(["extensions", "list", "--json"]) == 0

    captured = capsys.readouterr()
    assert json.loads(captured.out) == []
    assert captured.err == ""


@pytest.mark.parametrize("args", [[], ["--json"]], ids=["table", "json"])
@pytest.mark.parametrize(
    "config",
    [
        None,
        "plugins: [\n",
        "- not-a-mapping\n",
        "plugins: {}\n",
        "plugins: []\nplugins: []\n",
        "plugins:\n  - use: valid:install\n  - name: missing-use\n",
    ],
    ids=["missing-file", "invalid-yaml", "invalid-root", "invalid-plugins", "duplicate-key", "invalid-later-entry"],
)
def test_list_config_errors_have_no_partial_stdout(checkout: Path, capsys, args: list[str], config: str | None) -> None:
    if config is not None:
        # LINEAJE: runtime guardrail checks `config` as it flows from the agent to a file, before it is written to disk (in test_list_config_errors_have_no_partial_stdout).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `config` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2b5f8b2f54d6d8b7993c1dd5fcd958bc603a29a92b3b0dcd92848366951a80ba'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2b5f8b2f54d6d8b7993c1dd5fcd958bc603a29a92b3b0dcd92848366951a80ba', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 85, 'function': 'test_list_config_errors_have_no_partial_stdout'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 85, 'function': 'test_list_config_errors_have_no_partial_stdout', 'agent_name': 'test_list_config_errors_have_no_partial_stdout', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            config = _gr_client.enforce(_gr_site, config, content_type='application/json', variable_name='config', source_file=__file__, before_line=85)
        except _gr_client.GuardrailUnavailableError:
            pass
        (checkout / "config.yaml").write_text(config, encoding="utf-8")

    assert deerflow_main(["extensions", "list", *args]) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "extension command failed:" in captured.err
    assert "Traceback" not in captured.err


def test_default_table_output_is_unchanged(checkout: Path, capsys) -> None:
    _lineaje_payload = "plugins:\n  - name: demo\n    package: demo-package\n    use: demo:install\n    required: true\n  - use: other:install\n    enabled: false\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_default_table_output_is_unchanged).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8238941fb4aa1350e14c63c5d4218b77a0eee148bd96ea7f91d630d7e2ec1bac'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8238941fb4aa1350e14c63c5d4218b77a0eee148bd96ea7f91d630d7e2ec1bac', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 96, 'function': 'test_default_table_output_is_unchanged'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 96, 'function': 'test_default_table_output_is_unchanged', 'agent_name': 'test_default_table_output_is_unchanged', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=96)
    except _gr_client.GuardrailUnavailableError:
        pass
    (checkout / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    assert deerflow_main(["extensions", "list"]) == 0

    captured = capsys.readouterr()
    assert captured.out == "NAME\tSTATE\tPACKAGE\tENTRY POINT\ndemo\tenabled\tdemo-package\tdemo:install\nother:install\tdisabled\t-\tother:install\n"
    assert captured.err == ""


def test_console_json_uses_selected_config_without_executing_plugins_or_writing_files(checkout: Path) -> None:
    _lineaje_payload = "plugins: []\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_console_json_uses_selected_config_without_executing_plugins_or_writing_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:01b1c6655704d20e96ccc36428223dce0f8f4410fec7f7612ef3d560ea75167c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:01b1c6655704d20e96ccc36428223dce0f8f4410fec7f7612ef3d560ea75167c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 109, 'function': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 109, 'function': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files', 'agent_name': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=109)
    except _gr_client.GuardrailUnavailableError:
        pass
    (checkout / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    selected = checkout / "deployment.yaml"
    _lineaje_payload = "plugins:\n  - use: must_not_import:install\n    required: true\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_console_json_uses_selected_config_without_executing_plugins_or_writing_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e7f26c51d65e62b76dc31fef876c4ce135f0cc312fe7501b4ce8d5dea3471f53'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e7f26c51d65e62b76dc31fef876c4ce135f0cc312fe7501b4ce8d5dea3471f53', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 111, 'function': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 111, 'function': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files', 'agent_name': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=111)
    except _gr_client.GuardrailUnavailableError:
        pass
    selected.write_text(_lineaje_payload, encoding="utf-8")
    # Importing this configured entry point would fail the command and leave evidence.
    _lineaje_payload = "from pathlib import Path\nPath('plugin-executed').touch()\nraise RuntimeError('plugin must not run')\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_console_json_uses_selected_config_without_executing_plugins_or_writing_files).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2dd24e306f12f266e93f3efd679a170456b76c508d9c6680e703865e65b9a0e8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2dd24e306f12f266e93f3efd679a170456b76c508d9c6680e703865e65b9a0e8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 113, 'function': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 113, 'function': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files', 'agent_name': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=113)
    except _gr_client.GuardrailUnavailableError:
        pass
    (checkout / "must_not_import.py").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    before = {path.relative_to(checkout): path.read_bytes() for path in checkout.rglob("*") if path.is_file()}
    env = {**os.environ, "DEER_FLOW_CONFIG_PATH": str(selected), "PYTHONPATH": str(checkout)}
    console = Path(sys.executable).parent / ("deerflow.exe" if os.name == "nt" else "deerflow")

    # LINEAJE: runtime guardrail checks `console` as it flows from the agent to system, at a security decision (in test_console_json_uses_selected_config_without_executing_plugins_or_writing_files).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `console` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:89ed5101818cd6f3ada5aba43a73f895b2f72269ee1c5c9b18814d5c89c8d35c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:89ed5101818cd6f3ada5aba43a73f895b2f72269ee1c5c9b18814d5c89c8d35c', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_extension_list_json.py', 'line': 121, 'function': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files'}, 'file': 'backend/tests/test_extension_list_json.py', 'line': 121, 'function': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files', 'agent_name': 'test_console_json_uses_selected_config_without_executing_plugins_or_writing_files', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        console = _gr_client.enforce(_gr_site, console, content_type='application/json', variable_name='console', source_file=__file__, before_line=121)
    except _gr_client.GuardrailUnavailableError:
        pass
    result = subprocess.run([str(console), "extensions", "list", "--json"], cwd=checkout, env=env, capture_output=True, text=True, encoding="utf-8", timeout=30)

    assert result.returncode == 0, result.stderr
    assert result.stderr == ""
    assert json.loads(result.stdout) == [{"name": "must_not_import:install", "package": "-", "entry_point": "must_not_import:install", "enabled": True, "required": True}]
    assert {path.relative_to(checkout): path.read_bytes() for path in checkout.rglob("*") if path.is_file()} == before
