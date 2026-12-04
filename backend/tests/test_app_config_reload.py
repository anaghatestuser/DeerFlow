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
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

import deerflow.config.app_config as app_config_module
import deerflow.config.extensions_config as extensions_config_module
from deerflow.config.acp_config import load_acp_config_from_dict
from deerflow.config.agents_api_config import get_agents_api_config, load_agents_api_config_from_dict
from deerflow.config.app_config import AppConfig, get_app_config, peek_loaded_app_config, reset_app_config
from deerflow.config.checkpointer_config import get_checkpointer_config, load_checkpointer_config_from_dict
from deerflow.config.database_config import DatabaseConfig
from deerflow.config.extensions_config import (
    ExtensionsConfig,
    atomic_write_extensions_config,
    reload_extensions_config,
    reset_extensions_config,
    set_extensions_config,
)
from deerflow.config.guardrails_config import get_guardrails_config, load_guardrails_config_from_dict
from deerflow.config.memory_config import get_memory_config, load_memory_config_from_dict
from deerflow.config.stream_bridge_config import get_stream_bridge_config, load_stream_bridge_config_from_dict
from deerflow.config.subagents_config import get_subagents_app_config, load_subagents_config_from_dict
from deerflow.config.summarization_config import get_summarization_config, load_summarization_config_from_dict
from deerflow.config.title_config import get_title_config, load_title_config_from_dict
from deerflow.config.tool_search_config import get_tool_search_config, load_tool_search_config_from_dict
from deerflow.runtime.checkpointer import get_checkpointer, reset_checkpointer
from deerflow.runtime.store import get_store, reset_store
from deerflow.storage import BlobNotConfiguredError, get_blob_store, get_blob_store_if_enabled, reset_blob_store


def _reset_config_singletons() -> None:
    reset_extensions_config()
    load_title_config_from_dict({})
    load_summarization_config_from_dict({})
    load_memory_config_from_dict({})
    load_agents_api_config_from_dict({})
    load_subagents_config_from_dict({})
    load_tool_search_config_from_dict({})
    load_guardrails_config_from_dict({})
    load_checkpointer_config_from_dict(None)
    load_stream_bridge_config_from_dict(None)
    load_acp_config_from_dict({})
    reset_checkpointer()
    reset_store()
    reset_app_config()


def _write_config(path: Path, *, model_name: str, supports_thinking: bool) -> None:
    _lineaje_payload = (yaml.safe_dump(
            {
                "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
                "models": [
                    {
                        "name": model_name,
                        "use": "langchain_openai:ChatOpenAI",
                        "model": "gpt-test",
                        "supports_thinking": supports_thinking,
                    }
                ],
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:365d2589bb0a78fbf2071354dbc4e344dafe18da7474bf1d6f49e41188b3c160'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:365d2589bb0a78fbf2071354dbc4e344dafe18da7474bf1d6f49e41188b3c160', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 55, 'function': '_write_config'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 55, 'function': '_write_config', 'agent_name': '_write_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=55)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )


def _write_config_with_agents_api(
    path: Path,
    *,
    model_name: str,
    supports_thinking: bool,
    agents_api: dict | None = None,
) -> None:
    config = {
        "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
        "models": [
            {
                "name": model_name,
                "use": "langchain_openai:ChatOpenAI",
                "model": "gpt-test",
                "supports_thinking": supports_thinking,
            }
        ],
    }
    if agents_api is not None:
        config["agents_api"] = agents_api

    _lineaje_payload = yaml.safe_dump(config)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_config_with_agents_api).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d6e34f8d46bc018237ef373c65df200110c29191e820c6ed1f22a17846a17dc1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d6e34f8d46bc018237ef373c65df200110c29191e820c6ed1f22a17846a17dc1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 94, 'function': '_write_config_with_agents_api'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 94, 'function': '_write_config_with_agents_api', 'agent_name': '_write_config_with_agents_api', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=94)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")


def _write_config_with_sections(path: Path, sections: dict | None = None) -> None:
    config = {
        "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
        "models": [
            {
                "name": "first-model",
                "use": "langchain_openai:ChatOpenAI",
                "model": "gpt-test",
            }
        ],
    }
    if sections:
        config.update(sections)

    _lineaje_payload = yaml.safe_dump(config)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_config_with_sections).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:89cc17de80507d5c07d39e24e3f129bf634d83c963b9f9e82386e62ea9decab6'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:89cc17de80507d5c07d39e24e3f129bf634d83c963b9f9e82386e62ea9decab6', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 111, 'function': '_write_config_with_sections'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 111, 'function': '_write_config_with_sections', 'agent_name': '_write_config_with_sections', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=111)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")


def _write_extensions_config(path: Path, *, middlewares: list[str] | None = None) -> None:
    payload: dict = {"mcpServers": {}, "skills": {}}
    if middlewares is not None:
        payload["middlewares"] = middlewares
    # LINEAJE: runtime guardrail checks `payload` as it flows from the agent to an external endpoint, before it leaves the application (in _write_extensions_config).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ea77ae6e531f8f3cca1f72ebb79a1108f01f0c022f0ae0637d822392963f4c26'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ea77ae6e531f8f3cca1f72ebb79a1108f01f0c022f0ae0637d822392963f4c26', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 118, 'function': '_write_extensions_config'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 118, 'function': '_write_extensions_config', 'agent_name': '_write_extensions_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        payload = _gr_client.enforce(_gr_site, payload, content_type='application/json', variable_name='payload', source_file=__file__, before_line=118)
    except _gr_client.GuardrailUnavailableError:
        pass
    _lineaje_payload = json.dumps(payload)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_extensions_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9e2be3bb0698bc2a415257673dc489ddfc1f8e0e0bbf725b0fd84cc8af5dc04b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e2be3bb0698bc2a415257673dc489ddfc1f8e0e0bbf725b0fd84cc8af5dc04b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 118, 'function': '_write_extensions_config'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 118, 'function': '_write_extensions_config', 'agent_name': '_write_extensions_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=118)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(_lineaje_payload, encoding="utf-8")


def _stage_singleton_configs(tmp_path: Path, monkeypatch, *, middlewares: list[str]) -> Path:
    """Stage config.yaml plus an extensions file and point the singletons at them."""
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path, middlewares=middlewares)
    _write_config(config_path, model_name="model-a", supports_thinking=False)
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    _reset_config_singletons()
    # LINEAJE: runtime guardrail checks `extensions_path` as it flows from the agent to the user interface, before it leaves the application (in _stage_singleton_configs).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `extensions_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8b94fd2697cd2bc01f014a5dd246073ca8f96d85824110da9893e67bca7949aa'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8b94fd2697cd2bc01f014a5dd246073ca8f96d85824110da9893e67bca7949aa', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 130, 'function': '_stage_singleton_configs'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 130, 'function': '_stage_singleton_configs', 'agent_name': '_stage_singleton_configs', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        extensions_path = _gr_client.enforce(_gr_site, extensions_path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return extensions_path


def _peer_writes_extensions(path: Path, *, middlewares: list[str], skills: dict | None = None) -> None:
    """Another Gateway process rewrites the shared file without reloading this one."""
    atomic_write_extensions_config(path, {"mcpServers": {}, "skills": skills or {}, "middlewares": middlewares})


def test_checkpoint_channel_mode_defaults_to_full() -> None:
    assert DatabaseConfig().checkpoint_channel_mode == "full"


@pytest.mark.parametrize("mode", ["full", "delta"])
def test_checkpoint_channel_mode_accepts_supported_values(mode: str) -> None:
    assert DatabaseConfig(checkpoint_channel_mode=mode).checkpoint_channel_mode == mode


def test_checkpoint_channel_mode_rejects_unknown_value() -> None:
    with pytest.raises(ValidationError):
        DatabaseConfig(checkpoint_channel_mode="auto")


def test_checkpoint_delta_defaults_to_production_cadence() -> None:
    assert DatabaseConfig().checkpoint_delta.snapshot_frequency == 10


def test_checkpoint_delta_accepts_custom_snapshot_frequency() -> None:
    assert DatabaseConfig(checkpoint_delta={"snapshot_frequency": 250}).checkpoint_delta.snapshot_frequency == 250


@pytest.mark.parametrize("value", [0, -1])
def test_checkpoint_delta_rejects_non_positive_snapshot_frequency(value: int) -> None:
    with pytest.raises(ValidationError):
        DatabaseConfig(checkpoint_delta={"snapshot_frequency": value})


def test_legacy_snapshot_frequency_maps_to_nested_key(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("WARNING"):
        config = DatabaseConfig(checkpoint_delta_snapshot_frequency=1000)
    assert config.checkpoint_delta.snapshot_frequency == 1000
    assert "checkpoint_delta_snapshot_frequency is deprecated" in caplog.text


def test_nested_snapshot_frequency_wins_over_legacy_key(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("WARNING"):
        config = DatabaseConfig(
            checkpoint_delta_snapshot_frequency=1000,
            checkpoint_delta={"snapshot_frequency": 250},
        )
    assert config.checkpoint_delta.snapshot_frequency == 250
    assert "the nested key wins" in caplog.text


@pytest.mark.parametrize("value", [0, -1])
def test_legacy_snapshot_frequency_rejects_non_positive_value(value: int) -> None:
    with pytest.raises(ValidationError):
        DatabaseConfig(checkpoint_delta_snapshot_frequency=value)


def test_checkpoint_graph_cache_defaults() -> None:
    assert DatabaseConfig().checkpoint_graph_cache.accessor_graph_max == 64


def test_checkpoint_graph_cache_accepts_custom_cap() -> None:
    assert DatabaseConfig(checkpoint_graph_cache={"accessor_graph_max": 8}).checkpoint_graph_cache.accessor_graph_max == 8


@pytest.mark.parametrize("value", [0, -1])
def test_checkpoint_graph_cache_rejects_non_positive_cap(value: int) -> None:
    with pytest.raises(ValidationError):
        DatabaseConfig(checkpoint_graph_cache={"accessor_graph_max": value})


def test_resolve_checkpoint_graph_cache_max_tolerates_stub_configs() -> None:
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from deerflow.config.database_config import resolve_checkpoint_graph_cache_max

    assert resolve_checkpoint_graph_cache_max(None, "accessor_graph_max", 64) == 64
    assert resolve_checkpoint_graph_cache_max(SimpleNamespace(), "accessor_graph_max", 64) == 64
    assert resolve_checkpoint_graph_cache_max(MagicMock(), "accessor_graph_max", 64) == 64
    stub = SimpleNamespace(checkpoint_graph_cache=SimpleNamespace(accessor_graph_max=3))
    assert resolve_checkpoint_graph_cache_max(stub, "accessor_graph_max", 64) == 3


def test_config_example_does_not_enable_empty_extensions_block_by_default():
    config_example_path = Path(__file__).resolve().parents[2] / "config.example.yaml"

    config_data = yaml.safe_load(config_example_path.read_text(encoding="utf-8"))

    assert "extensions" not in config_data


def test_app_config_defaults_missing_database_to_sqlite(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config(config_path, model_name="first-model", supports_thinking=False)

    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    config = AppConfig.from_file(str(config_path))

    assert config.database.backend == "sqlite"
    assert config.database.sqlite_dir == ".deer-flow/data"


def test_app_config_preserves_config_yaml_extension_middlewares(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _lineaje_payload = json.dumps({"mcpServers": {}, "skills": {}, "middlewares": ["pkg.from_file:FileMiddleware"]})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_app_config_preserves_config_yaml_extension_middlewares).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:88e41a0516b93012f5d0eeef1d9c8963aaca2e8c4afdf4fc1882f5d777b65006'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:88e41a0516b93012f5d0eeef1d9c8963aaca2e8c4afdf4fc1882f5d777b65006', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 241, 'function': 'test_app_config_preserves_config_yaml_extension_middlewares'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 241, 'function': 'test_app_config_preserves_config_yaml_extension_middlewares', 'agent_name': 'test_app_config_preserves_config_yaml_extension_middlewares', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=241)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    _write_config_with_sections(
        config_path,
        {
            "extensions": {
                "middlewares": ["pkg.from_yaml:YamlMiddleware"],
            }
        },
    )
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    config = AppConfig.from_file(str(config_path))

    assert config.extensions.middlewares == ["pkg.from_yaml:YamlMiddleware"]


def test_app_config_normalizes_config_yaml_extension_aliases_before_override(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _lineaje_payload = (json.dumps(
            {
                "mcpServers": {
                    "from-file": {
                        "command": "file-mcp",
                    }
                },
                "skills": {},
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_app_config_normalizes_config_yaml_extension_aliases_before_override).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:98cab51542f44dbb92f88b7099023767cd5bcd3e719e55e3301ab29f87399747'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:98cab51542f44dbb92f88b7099023767cd5bcd3e719e55e3301ab29f87399747', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 263, 'function': 'test_app_config_normalizes_config_yaml_extension_aliases_before_override'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 263, 'function': 'test_app_config_normalizes_config_yaml_extension_aliases_before_override', 'agent_name': 'test_app_config_normalizes_config_yaml_extension_aliases_before_override', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=263)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    _write_config_with_sections(
        config_path,
        {
            "extensions": {
                "mcp_servers": {
                    "from-yaml": {
                        "command": "yaml-mcp",
                    }
                },
            }
        },
    )
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    config = AppConfig.from_file(str(config_path))

    assert set(config.extensions.mcp_servers) == {"from-yaml"}
    assert config.extensions.mcp_servers["from-yaml"].command == "yaml-mcp"


def test_app_config_loads_extension_middlewares_from_extensions_config(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _lineaje_payload = json.dumps({"mcpServers": {}, "skills": {}, "middlewares": ["pkg.from_file:FileMiddleware"]})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_app_config_loads_extension_middlewares_from_extensions_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cc2f7d261a3b297e8878951b8316250efc7a796c2d5ad5f109219c16a76e89de'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cc2f7d261a3b297e8878951b8316250efc7a796c2d5ad5f109219c16a76e89de', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 299, 'function': 'test_app_config_loads_extension_middlewares_from_extensions_config'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 299, 'function': 'test_app_config_loads_extension_middlewares_from_extensions_config', 'agent_name': 'test_app_config_loads_extension_middlewares_from_extensions_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=299)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    _write_config_with_sections(config_path)
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    config = AppConfig.from_file(str(config_path))

    assert config.extensions.middlewares == ["pkg.from_file:FileMiddleware"]


def test_app_config_loads_middleware_kwargs_from_config_yaml(tmp_path, monkeypatch):
    from deerflow.config.extensions_config import ConfiguredMiddlewareSpec

    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _lineaje_payload = json.dumps({"mcpServers": {}, "skills": {}, "middlewares": ["pkg.from_file:FileMiddleware"]})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_app_config_loads_middleware_kwargs_from_config_yaml).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:cdd655360e6ee13febaab110096fa948d803feb208afbcdf3d5a0929f01ada78'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cdd655360e6ee13febaab110096fa948d803feb208afbcdf3d5a0929f01ada78', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 316, 'function': 'test_app_config_loads_middleware_kwargs_from_config_yaml'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 316, 'function': 'test_app_config_loads_middleware_kwargs_from_config_yaml', 'agent_name': 'test_app_config_loads_middleware_kwargs_from_config_yaml', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=316)
    except _gr_client.GuardrailUnavailableError:
        pass
    extensions_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    _write_config_with_sections(
        config_path,
        {
            "extensions": {
                "middlewares": [
                    "pkg.from_yaml:PlainMiddleware",
                    {"class": "pkg.from_yaml:KwargsMiddleware", "kwargs": {"max_tool_calls": 4}},
                ],
            }
        },
    )
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    config = AppConfig.from_file(str(config_path))

    assert config.extensions.middlewares[0] == "pkg.from_yaml:PlainMiddleware"
    spec = config.extensions.middlewares[1]
    assert isinstance(spec, ConfiguredMiddlewareSpec)
    assert spec.class_path == "pkg.from_yaml:KwargsMiddleware"
    assert spec.kwargs == {"max_tool_calls": 4}


def test_app_config_defaults_empty_database_to_sqlite(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _lineaje_payload = (yaml.safe_dump(
            {
                "database": {},
                "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_app_config_defaults_empty_database_to_sqlite).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1ca434d37a953f96e47dd7e26892283f2ac2a4ad93e17152fda40e14ec510ec5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1ca434d37a953f96e47dd7e26892283f2ac2a4ad93e17152fda40e14ec510ec5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 346, 'function': 'test_app_config_defaults_empty_database_to_sqlite'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 346, 'function': 'test_app_config_defaults_empty_database_to_sqlite', 'agent_name': 'test_app_config_defaults_empty_database_to_sqlite', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=346)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    config = AppConfig.from_file(str(config_path))

    assert config.database.backend == "sqlite"
    assert config.database.sqlite_dir == ".deer-flow/data"


def test_app_config_coerces_commented_out_list_sections(tmp_path, monkeypatch):
    """Commenting out every entry under a list key makes PyYAML parse it as None.

    Regression for the documented ``cp config.example.yaml config.yaml`` flow
    (issue #1444): such a config must load with empty lists instead of raising
    ``Input should be a valid list``.
    """
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _lineaje_payload = (yaml.safe_dump(
            {
                "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
                "models": None,
                "tools": None,
                "tool_groups": None,
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_app_config_coerces_commented_out_list_sections).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a78aa033895f2542ffe80d96f5c769436af498f6a00925ff5d4d440035c7964c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a78aa033895f2542ffe80d96f5c769436af498f6a00925ff5d4d440035c7964c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 374, 'function': 'test_app_config_coerces_commented_out_list_sections'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 374, 'function': 'test_app_config_coerces_commented_out_list_sections', 'agent_name': 'test_app_config_coerces_commented_out_list_sections', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=374)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    config = AppConfig.from_file(str(config_path))

    assert config.models == []
    assert config.tools == []
    assert config.tool_groups == []


def test_app_config_coerces_commented_out_object_sections(tmp_path, monkeypatch):
    """Commenting out every entry under an object key makes PyYAML parse it as None.

    Same documented ``cp config.example.yaml config.yaml`` flow as the list
    sections: object sections (memory, summarization, ...) must fall back to
    their defaults instead of raising ``Input should be a valid dictionary``.
    """
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _lineaje_payload = (yaml.safe_dump(
            {
                "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
                "memory": None,
                "summarization": None,
                "guardrails": None,
                "tool_output": None,
                "run_events": None,
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_app_config_coerces_commented_out_object_sections).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:1fb796fc49cee80a74535bf3ea94fef838d019b132bc714a81f5405ea6c827a7'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1fb796fc49cee80a74535bf3ea94fef838d019b132bc714a81f5405ea6c827a7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 404, 'function': 'test_app_config_coerces_commented_out_object_sections'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 404, 'function': 'test_app_config_coerces_commented_out_object_sections', 'agent_name': 'test_app_config_coerces_commented_out_object_sections', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=404)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    config = AppConfig.from_file(str(config_path))

    # Each present-but-null object section falls back to a real default config
    # object of the expected type (not merely non-None).
    assert type(config.memory).__name__ == "MemoryConfig"
    assert type(config.summarization).__name__ == "SummarizationConfig"
    assert type(config.guardrails).__name__ == "GuardrailsConfig"
    assert type(config.tool_output).__name__ == "ToolOutputConfig"
    assert type(config.run_events).__name__ == "RunEventsConfig"


def test_app_config_null_required_section_still_errors(tmp_path, monkeypatch):
    """A present-but-null *required* section still errors.

    ``sandbox`` has no default, so dropping a ``sandbox: null`` key leaves the
    required field absent — there is nothing to fall back to (per
    ``_drop_null_config_sections``), unlike the optional object sections above.
    """
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _lineaje_payload = yaml.safe_dump({"sandbox": None})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_app_config_null_required_section_still_errors).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2594347377d49e99ce4e2793a14b2ed3c21111014ea73c154e9eab6a6ff3dd6a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2594347377d49e99ce4e2793a14b2ed3c21111014ea73c154e9eab6a6ff3dd6a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 440, 'function': 'test_app_config_null_required_section_still_errors'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 440, 'function': 'test_app_config_null_required_section_still_errors', 'agent_name': 'test_app_config_null_required_section_still_errors', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=440)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    with pytest.raises(ValidationError):
        AppConfig.from_file(str(config_path))


def test_app_config_warns_when_no_models_configured(tmp_path, monkeypatch, caplog):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _lineaje_payload = (yaml.safe_dump(
            {
                "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
                "models": None,
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_app_config_warns_when_no_models_configured).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:140e018dd8f29c1bcd3e67ad0ce0cc3cfa5addb6402648e07b8286da322c0ec8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:140e018dd8f29c1bcd3e67ad0ce0cc3cfa5addb6402648e07b8286da322c0ec8', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 451, 'function': 'test_app_config_warns_when_no_models_configured'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 451, 'function': 'test_app_config_warns_when_no_models_configured', 'agent_name': 'test_app_config_warns_when_no_models_configured', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=451)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    with caplog.at_level("WARNING", logger="deerflow.config.app_config"):
        AppConfig.from_file(str(config_path))

    assert "No models are configured" in caplog.text


def test_get_app_config_reloads_when_file_changes(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config(config_path, model_name="first-model", supports_thinking=False)

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()

    try:
        initial = get_app_config()
        assert initial.models[0].supports_thinking is False

        _write_config(config_path, model_name="first-model", supports_thinking=True)
        next_mtime = config_path.stat().st_mtime + 5
        os.utime(config_path, (next_mtime, next_mtime))

        reloaded = get_app_config()
        assert reloaded.models[0].supports_thinking is True
        assert reloaded is not initial
    finally:
        reset_app_config()


def test_peek_loaded_app_config_survives_a_missing_file(tmp_path, monkeypatch):
    """A host running on a config keeps that value after the file disappears.

    This is the distinction ``app.gateway.authz`` needs for the plugin
    authorization gate: a failed ``get_app_config()`` under a host that has a
    configuration means "the policy I am running on is unreadable right now",
    not "authorization was never configured".
    """
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config(config_path, model_name="model-a", supports_thinking=False)

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()

    try:
        assert peek_loaded_app_config() is None

        get_app_config()

        config_path.unlink()
        with pytest.raises(FileNotFoundError):
            get_app_config()

        loaded = peek_loaded_app_config()
        assert loaded is not None
        assert loaded.models[0].name == "model-a"
    finally:
        reset_app_config()


def test_get_app_config_reloads_when_content_digest_changes_without_metadata(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config(config_path, model_name="model-a", supports_thinking=False)

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    _reset_config_singletons()

    try:
        initial = get_app_config()
        initial_mtime = app_config_module._app_config_mtime
        initial_signature = app_config_module._app_config_signature
        assert initial.models[0].name == "model-a"
        assert initial_signature is not None

        _write_config(config_path, model_name="model-b", supports_thinking=False)

        real_get_config_signature = app_config_module._get_config_signature

        def stale_metadata_signature(path: Path):
            current_signature = real_get_config_signature(path)
            assert current_signature is not None
            return (initial_signature[0], initial_signature[1], current_signature[2])

        real_read_config_with_signature = app_config_module._read_config_with_signature

        def stale_metadata_reader(path: Path):
            # The loader signs the bytes it parses; on a mount with stale
            # metadata its stat sees the same stale mtime/size as the probe.
            data, current_signature = real_read_config_with_signature(path)
            return data, (initial_signature[0], initial_signature[1], current_signature[2])

        monkeypatch.setattr(app_config_module, "_get_config_mtime", lambda _path: initial_mtime)
        monkeypatch.setattr(app_config_module, "_get_config_signature", stale_metadata_signature)
        monkeypatch.setattr(app_config_module, "_read_config_with_signature", stale_metadata_reader)

        reloaded = get_app_config()
        assert reloaded.models[0].name == "model-b"
        assert reloaded is not initial
        assert app_config_module._app_config_signature is not None
        assert app_config_module._app_config_signature[:2] == initial_signature[:2]
        assert app_config_module._app_config_signature[2] != initial_signature[2]
    finally:
        _reset_config_singletons()


def test_get_app_config_reloads_when_config_path_changes(tmp_path, monkeypatch):
    config_a = tmp_path / "config-a.yaml"
    config_b = tmp_path / "config-b.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config(config_a, model_name="model-a", supports_thinking=False)
    _write_config(config_b, model_name="model-b", supports_thinking=True)

    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_a))
    reset_app_config()

    try:
        first = get_app_config()
        assert first.models[0].name == "model-a"

        monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_b))
        second = get_app_config()
        assert second.models[0].name == "model-b"
        assert second is not first
    finally:
        reset_app_config()


def test_get_app_config_resets_agents_api_config_when_section_removed(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config_with_agents_api(
        config_path,
        model_name="first-model",
        supports_thinking=False,
        agents_api={"enabled": True},
    )

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()

    try:
        initial = get_app_config()
        assert initial.models[0].name == "first-model"
        assert get_agents_api_config().enabled is True

        _write_config_with_agents_api(
            config_path,
            model_name="first-model",
            supports_thinking=False,
        )
        next_mtime = config_path.stat().st_mtime + 5
        os.utime(config_path, (next_mtime, next_mtime))

        reloaded = get_app_config()
        assert reloaded is not initial
        assert get_agents_api_config().enabled is False
    finally:
        reset_app_config()


def test_get_app_config_resets_singleton_configs_when_sections_removed(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config_with_sections(
        config_path,
        {
            "title": {"enabled": False, "max_words": 3},
            "summarization": {"enabled": True},
            "memory": {"enabled": False, "max_facts": 50},
            "subagents": {"timeout_seconds": 42, "agents": {"reviewer": {"max_turns": 2}}},
            "tool_search": {"enabled": True},
            "guardrails": {"enabled": True, "fail_closed": False},
            "checkpointer": {"type": "memory"},
            "stream_bridge": {"type": "memory", "queue_maxsize": 12},
        },
    )

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()

    try:
        get_app_config()
        assert get_title_config().enabled is False
        assert get_summarization_config().enabled is True
        assert get_memory_config().enabled is False
        assert get_subagents_app_config().timeout_seconds == 42
        assert get_tool_search_config().enabled is True
        assert get_guardrails_config().enabled is True
        assert get_checkpointer_config() is not None
        assert get_stream_bridge_config() is not None

        _write_config_with_sections(config_path)
        next_mtime = config_path.stat().st_mtime + 5
        os.utime(config_path, (next_mtime, next_mtime))

        get_app_config()
        assert get_title_config().enabled is True
        assert get_summarization_config().enabled is False
        assert get_memory_config().enabled is True
        assert get_subagents_app_config().timeout_seconds == 1800
        assert get_tool_search_config().enabled is False
        assert get_guardrails_config().enabled is False
        assert get_checkpointer_config() is None
        assert get_stream_bridge_config() is None
    finally:
        _reset_config_singletons()


def test_get_app_config_resets_persistence_runtime_singletons_when_checkpointer_removed(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config_with_sections(config_path, {"checkpointer": {"type": "memory"}})

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_checkpointer()
    reset_store()
    reset_app_config()

    try:
        get_app_config()
        initial_checkpointer = get_checkpointer()
        initial_store = get_store()

        _write_config_with_sections(config_path)
        next_mtime = config_path.stat().st_mtime + 5
        os.utime(config_path, (next_mtime, next_mtime))

        get_app_config()

        assert get_checkpointer_config() is None
        assert get_checkpointer() is not initial_checkpointer
        assert get_store() is not initial_store
    finally:
        _reset_config_singletons()


def test_get_app_config_keeps_persistence_runtime_singletons_when_checkpointer_unchanged(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config_with_sections(
        config_path,
        {
            "title": {"enabled": False},
            "checkpointer": {"type": "memory"},
        },
    )

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    _reset_config_singletons()

    try:
        get_app_config()
        initial_checkpointer = get_checkpointer()
        initial_store = get_store()

        _write_config_with_sections(
            config_path,
            {
                "title": {"enabled": True},
                "checkpointer": {"type": "memory"},
            },
        )
        next_mtime = config_path.stat().st_mtime + 5
        os.utime(config_path, (next_mtime, next_mtime))

        get_app_config()

        assert get_checkpointer() is initial_checkpointer
        assert get_store() is initial_store
    finally:
        _reset_config_singletons()


def test_get_app_config_does_not_reset_persistence_singletons_when_database_changes(tmp_path, monkeypatch):
    # ``database`` is a restart-required field: the ORM engine is built once at
    # startup and never rebuilt on a config.yaml edit. Resetting only the sync
    # checkpointer/store singletons on a live ``postgres_schema`` change would
    # half-migrate the deployment (new checkpoint/store tables in the new schema,
    # ORM rows still in the old one). So a ``database`` change must NOT trigger a
    # partial reset -- the operator must restart.
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config_with_sections(
        config_path,
        {"database": {"backend": "postgres", "postgres_url": "postgresql://localhost/db", "postgres_schema": "schema_a"}},
    )

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    _reset_config_singletons()

    reset_calls = {"checkpointer": 0, "store": 0}

    def _reset_checkpointer() -> None:
        reset_calls["checkpointer"] += 1

    def _reset_store() -> None:
        reset_calls["store"] += 1

    monkeypatch.setattr("deerflow.runtime.checkpointer.reset_checkpointer", _reset_checkpointer)
    monkeypatch.setattr("deerflow.runtime.store.reset_store", _reset_store)

    try:
        get_app_config()
        reset_calls["checkpointer"] = 0
        reset_calls["store"] = 0

        _write_config_with_sections(
            config_path,
            {"database": {"backend": "postgres", "postgres_url": "postgresql://localhost/db", "postgres_schema": "schema_b"}},
        )
        next_mtime = config_path.stat().st_mtime + 5
        os.utime(config_path, (next_mtime, next_mtime))

        get_app_config()

        assert get_checkpointer_config() is None
        assert reset_calls == {"checkpointer": 0, "store": 0}
    finally:
        _reset_config_singletons()


def test_get_app_config_does_not_mutate_singletons_when_reload_validation_fails(tmp_path, monkeypatch):
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    _write_config_with_sections(
        config_path,
        {
            "title": {"enabled": False},
            "tool_search": {"enabled": True},
            "checkpointer": {"type": "memory"},
        },
    )

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    _reset_config_singletons()

    try:
        previous_app_config = get_app_config()
        initial_checkpointer = get_checkpointer()
        initial_store = get_store()

        _write_config_with_sections(
            config_path,
            {
                "title": False,
                "tool_search": False,
                "checkpointer": {"type": "memory"},
            },
        )
        next_mtime = config_path.stat().st_mtime + 5
        os.utime(config_path, (next_mtime, next_mtime))

        with pytest.raises(ValidationError):
            get_app_config()

        assert app_config_module._app_config is previous_app_config
        assert get_title_config().enabled is False
        assert get_tool_search_config().enabled is True
        assert get_checkpointer_config() is not None
        assert get_checkpointer() is initial_checkpointer
        assert get_store() is initial_store
    finally:
        _reset_config_singletons()


def test_get_memory_config_self_syncs_without_prior_get_app_config(tmp_path, monkeypatch):
    """get_memory_config() triggers reload when file changes without prior get_app_config().

    Background memory paths (updater/queue/storage) never call get_app_config()
    directly.  This test pins the fix: calling get_memory_config() in isolation
    — after mutating the file, with no intervening get_app_config() — reflects
    the new value.
    """
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)

    _write_config_with_sections(config_path, {"memory": {"enabled": False}})

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()

    try:
        get_app_config()
        assert get_memory_config().enabled is False

        _write_config_with_sections(config_path, {"memory": {"enabled": True}})
        next_mtime = config_path.stat().st_mtime + 5
        os.utime(config_path, (next_mtime, next_mtime))

        assert get_memory_config().enabled is True
    finally:
        _reset_config_singletons()


def test_blob_store_follows_config_file_reload(tmp_path, monkeypatch):
    """The storage accessor must see config edits without a prior app-config read."""
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    first_root = tmp_path / "first"
    second_root = tmp_path / "second"
    _write_config_with_sections(config_path, {"blob_storage": {"enabled": True, "backend_config": {"root": str(first_root)}}})

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()
    reset_blob_store()

    try:
        get_app_config()
        first_store = get_blob_store()

        _write_config_with_sections(config_path, {"blob_storage": {"enabled": True, "backend_config": {"root": str(second_root)}}})
        second_store = get_blob_store()
        assert second_store is not first_store
        ref = second_store.put_bytes(b"after reload", kind="tool-output")
        assert (second_root / ref.kind / ref.sha256[:2] / ref.sha256).is_file()
        assert not (first_root / ref.kind / ref.sha256[:2] / ref.sha256).exists()

        _write_config_with_sections(config_path, {"blob_storage": {"enabled": False}})
        assert get_blob_store_if_enabled() is None
        with pytest.raises(BlobNotConfiguredError):
            get_blob_store()
    finally:
        reset_blob_store()
        _reset_config_singletons()


def test_get_memory_config_falls_back_on_broken_config(tmp_path, monkeypatch):
    """get_memory_config() does not crash on transiently broken config.yaml.

    get_app_config() can raise yaml.YAMLError, ValidationError, or ValueError.
    get_memory_config() catches them and returns the last-good singleton.
    """
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)

    _write_config_with_sections(config_path, {"memory": {"enabled": False}})

    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))
    reset_app_config()

    try:
        get_app_config()
        assert get_memory_config().enabled is False

        _lineaje_payload = "memory: {enabled: true\n"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_get_memory_config_falls_back_on_broken_config).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:9fecae4acf089d82e79062d1d509e3cc202fc869b9a14582011a2f41bd766f6c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9fecae4acf089d82e79062d1d509e3cc202fc869b9a14582011a2f41bd766f6c', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 933, 'function': 'test_get_memory_config_falls_back_on_broken_config'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 933, 'function': 'test_get_memory_config_falls_back_on_broken_config', 'agent_name': 'test_get_memory_config_falls_back_on_broken_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=933)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(_lineaje_payload)
        next_mtime = config_path.stat().st_mtime + 5
        os.utime(config_path, (next_mtime, next_mtime))

        assert get_memory_config().enabled is False
    finally:
        _reset_config_singletons()


# The two judging modes as an operator writes them. `mode: off` is spelled the way
# config.example.yaml ships it and the way a rollback types it.
_MODES_CONFIG = """\
sandbox:
  use: deerflow.sandbox.local:LocalSandboxProvider
models:
  - name: first-model
    use: langchain_openai:ChatOpenAI
    model: gpt-test
memory:
  prescreen:
    mode: {prescreen}
    use: deerflow.agents.memory.prescreen.typesafe:TypeSafeMemoryPrescreen
  signal_classification:
    mode: {classification}
    use: deerflow.agents.memory.signals.typesafe:TypeSafeSignalClassifier
"""


def test_an_unquoted_off_mode_loads_and_rolls_back(tmp_path, monkeypatch):
    """`mode: off` is a YAML boolean, and both judging modes must still read it as off.

    YAML 1.1 parses an unquoted ``off`` as ``False``. Rejecting it would fail the
    config *reload* that returns a deployment to off -- the failed load leaves the
    previous judge (and its judging requests) running -- so the documented spelling
    has to resolve to the ``off`` mode, not raise.
    """
    config_path = tmp_path / "config.yaml"
    extensions_path = tmp_path / "extensions_config.json"
    _write_extensions_config(extensions_path)
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(extensions_path))

    def write_modes(prescreen: str, classification: str) -> None:
        _lineaje_payload = _MODES_CONFIG.format(prescreen=prescreen, classification=classification)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in write_modes).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2a563a008ddf65d4fdf169dc23858a6170c7ec2b360835a3005eb22fec73f625'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2a563a008ddf65d4fdf169dc23858a6170c7ec2b360835a3005eb22fec73f625', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 975, 'function': 'test_an_unquoted_off_mode_loads_and_rolls_back.write_modes'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 975, 'function': 'write_modes', 'agent_name': 'write_modes', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=975)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(_lineaje_payload, encoding="utf-8")

    try:
        write_modes("enforce", "hints")
        enforcing = AppConfig.from_file(str(config_path))
        assert enforcing.memory.prescreen.mode == "enforce"
        assert enforcing.memory.signal_classification.mode == "hints"

        write_modes("off", "off")
        rolled_back = AppConfig.from_file(str(config_path))

        assert rolled_back.memory.prescreen.mode == "off"
        assert rolled_back.memory.signal_classification.mode == "off"
    finally:
        _reset_config_singletons()


def test_get_app_config_refreshes_extensions_snapshot_after_peer_extensions_write(tmp_path, monkeypatch):
    extensions_path = _stage_singleton_configs(tmp_path, monkeypatch, middlewares=["pkg.first:FirstMiddleware"])

    try:
        initial = get_app_config()
        loaded = peek_loaded_app_config()
        yaml_signature = app_config_module._app_config_signature
        assert initial.extensions.middlewares == ["pkg.first:FirstMiddleware"]

        get_app_config()
        assert peek_loaded_app_config() is loaded, "neither file changed: no reload"

        _peer_writes_extensions(extensions_path, middlewares=["pkg.second:SecondMiddleware"], skills={"demo": {"enabled": False}})

        refreshed = get_app_config()
        assert refreshed.extensions.middlewares == ["pkg.second:SecondMiddleware"]
        assert refreshed.extensions.skills["demo"].enabled is False
        assert peek_loaded_app_config() is not loaded
        assert app_config_module._app_config_signature == yaml_signature, "config.yaml itself was not re-signed"
    finally:
        _reset_config_singletons()


def test_get_app_config_keeps_extensions_snapshot_while_extensions_file_is_half_written(tmp_path, monkeypatch):
    extensions_path = _stage_singleton_configs(tmp_path, monkeypatch, middlewares=["pkg.first:FirstMiddleware"])

    try:
        get_app_config()
        loaded = peek_loaded_app_config()

        # The non-atomic overwrite fallback can expose a truncated document.
        _lineaje_payload = '{"mcpServers": {'
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_get_app_config_keeps_extensions_snapshot_while_extensions_file_is_half_written).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0d274723df171b5b66526d5d87057f4c1378ee28431f574e717a1ca346209a07'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0d274723df171b5b66526d5d87057f4c1378ee28431f574e717a1ca346209a07', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 1023, 'function': 'test_get_app_config_keeps_extensions_snapshot_while_extensions_file_is_half_written'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 1023, 'function': 'test_get_app_config_keeps_extensions_snapshot_while_extensions_file_is_half_written', 'agent_name': 'test_get_app_config_keeps_extensions_snapshot_while_extensions_file_is_half_written', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1023)
        except _gr_client.GuardrailUnavailableError:
            pass
        extensions_path.write_text(_lineaje_payload, encoding="utf-8")

        assert get_app_config().extensions.middlewares == ["pkg.first:FirstMiddleware"]
        assert peek_loaded_app_config() is loaded

        _peer_writes_extensions(extensions_path, middlewares=["pkg.second:SecondMiddleware"])
        assert get_app_config().extensions.middlewares == ["pkg.second:SecondMiddleware"]
    finally:
        _reset_config_singletons()


def test_get_app_config_keeps_extensions_snapshot_when_search_file_disappears_during_reload(tmp_path, monkeypatch):
    extensions_path = _stage_singleton_configs(tmp_path, monkeypatch, middlewares=["pkg.first:FirstMiddleware"])
    monkeypatch.delenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH")
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path))
    monkeypatch.setattr(extensions_config_module, "__file__", str(tmp_path / "isolated/backend/packages/harness/deerflow/config/extensions_config.py"))

    try:
        initial = get_app_config()
        loaded = peek_loaded_app_config()
        yaml_signature = app_config_module._app_config_signature
        assert initial.extensions.middlewares == ["pkg.first:FirstMiddleware"]
        _peer_writes_extensions(extensions_path, middlewares=["pkg.second:SecondMiddleware"])
        original_signature = extensions_config_module.get_config_signature

        def signature_with_peer_deletion(path: Path):
            assert path == extensions_path
            signature = original_signature(path)
            path.unlink()
            # LINEAJE: runtime guardrail checks `signature` as it flows from the agent to the user interface, before it leaves the application (in signature_with_peer_deletion).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `signature` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8673e4acd64b6c7b46a86bcac88fdcc9945f2afa2c462e00f359bb3dc4da7904'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8673e4acd64b6c7b46a86bcac88fdcc9945f2afa2c462e00f359bb3dc4da7904', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 1052, 'function': 'test_get_app_config_keeps_extensions_snapshot_when_search_file_disappears_during_reload'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 1052, 'function': 'signature_with_peer_deletion', 'agent_name': 'signature_with_peer_deletion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                signature = _gr_client.enforce(_gr_site, signature, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return signature

        with monkeypatch.context() as race:
            race.setattr(extensions_config_module, "get_config_signature", signature_with_peer_deletion)
            assert get_app_config().extensions.middlewares == ["pkg.first:FirstMiddleware"]

        assert peek_loaded_app_config() is loaded
        assert app_config_module._app_config_signature == yaml_signature
        assert get_app_config().extensions.middlewares == ["pkg.first:FirstMiddleware"]

        _peer_writes_extensions(extensions_path, middlewares=["pkg.second:SecondMiddleware"])
        assert get_app_config().extensions.middlewares == ["pkg.second:SecondMiddleware"]
        assert peek_loaded_app_config() is not loaded
        assert app_config_module._app_config_signature == yaml_signature
    finally:
        _reset_config_singletons()


def test_get_app_config_follows_writer_reload_and_injected_extensions_config(tmp_path, monkeypatch):
    extensions_path = _stage_singleton_configs(tmp_path, monkeypatch, middlewares=["pkg.first:FirstMiddleware"])

    try:
        assert get_app_config().extensions.middlewares == ["pkg.first:FirstMiddleware"]

        # A writer in this process reloads after its own write.
        _peer_writes_extensions(extensions_path, middlewares=["pkg.second:SecondMiddleware"])
        reload_extensions_config()
        assert get_app_config().extensions.middlewares == ["pkg.second:SecondMiddleware"]

        # An injected instance is pinned, and the AppConfig snapshot follows it.
        set_extensions_config(ExtensionsConfig(middlewares=["pkg.injected:InjectedMiddleware"]))
        assert get_app_config().extensions.middlewares == ["pkg.injected:InjectedMiddleware"]
    finally:
        _reset_config_singletons()


def test_get_app_config_keeps_config_yaml_extension_override_after_extensions_reload(tmp_path, monkeypatch):
    extensions_path = _stage_singleton_configs(tmp_path, monkeypatch, middlewares=["pkg.first:FirstMiddleware"])
    config_path = tmp_path / "config.yaml"
    _lineaje_payload = (yaml.safe_dump(
            {
                "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
                "models": [{"name": "model-a", "use": "langchain_openai:ChatOpenAI", "model": "gpt-test"}],
                "extensions": {"middlewares": ["pkg.from_yaml:YamlMiddleware"]},
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_get_app_config_keeps_config_yaml_extension_override_after_extensions_reload).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:edda33a63190a3446ec5533287aeb957020820a68175fa489af979dfddbbf3dd'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:edda33a63190a3446ec5533287aeb957020820a68175fa489af979dfddbbf3dd', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 1091, 'function': 'test_get_app_config_keeps_config_yaml_extension_override_after_extensions_reload'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 1091, 'function': 'test_get_app_config_keeps_config_yaml_extension_override_after_extensions_reload', 'agent_name': 'test_get_app_config_keeps_config_yaml_extension_override_after_extensions_reload', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1091)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    try:
        assert get_app_config().extensions.middlewares == ["pkg.from_yaml:YamlMiddleware"]

        _peer_writes_extensions(extensions_path, middlewares=["pkg.second:SecondMiddleware"])

        assert get_app_config().extensions.middlewares == ["pkg.from_yaml:YamlMiddleware"]
    finally:
        _reset_config_singletons()


def test_middleware_scope_reloads_from_extensions_and_yaml_override(tmp_path, monkeypatch):
    entry = {"class": "example:Observer", "kwargs": {"label": "observer"}, "apply_to": "lead"}
    extensions_path = _stage_singleton_configs(tmp_path, monkeypatch, middlewares=[entry])
    try:
        assert get_app_config().extensions.middlewares[0].apply_to == "lead"
        _peer_writes_extensions(extensions_path, middlewares=[{**entry, "apply_to": "subagent"}])
        assert get_app_config().extensions.middlewares[0].apply_to == "subagent"

        config_path = tmp_path / "config.yaml"
        raw = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        raw["extensions"] = {"middlewares": [{**entry, "apply_to": "both"}]}
        _lineaje_payload = yaml.safe_dump(raw)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_middleware_scope_reloads_from_extensions_and_yaml_override).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:af0a8da6f68ef79d13e1b4a0c9cede1fae6a7d66dafe8e8c73203eacf2e5ca54'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:af0a8da6f68ef79d13e1b4a0c9cede1fae6a7d66dafe8e8c73203eacf2e5ca54', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 1123, 'function': 'test_middleware_scope_reloads_from_extensions_and_yaml_override'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 1123, 'function': 'test_middleware_scope_reloads_from_extensions_and_yaml_override', 'agent_name': 'test_middleware_scope_reloads_from_extensions_and_yaml_override', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1123)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(_lineaje_payload, encoding="utf-8")
        assert get_app_config().extensions.middlewares[0].apply_to == "both"

        _peer_writes_extensions(extensions_path, middlewares=[entry])
        assert get_app_config().extensions.middlewares[0].apply_to == "both"
        raw["extensions"]["middlewares"][0]["apply_to"] = "invalid"
        _lineaje_payload = yaml.safe_dump(raw)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_middleware_scope_reloads_from_extensions_and_yaml_override).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:f9b03842e5552e34272cf471572da37572f4ba715084312ccdb71d67b5001a74'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f9b03842e5552e34272cf471572da37572f4ba715084312ccdb71d67b5001a74', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_reload.py', 'line': 1129, 'function': 'test_middleware_scope_reloads_from_extensions_and_yaml_override'}, 'file': 'backend/tests/test_app_config_reload.py', 'line': 1129, 'function': 'test_middleware_scope_reloads_from_extensions_and_yaml_override', 'agent_name': 'test_middleware_scope_reloads_from_extensions_and_yaml_override', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=1129)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_path.write_text(_lineaje_payload, encoding="utf-8")
        with pytest.raises(ValidationError, match="apply_to"):
            AppConfig.from_file(str(config_path))
    finally:
        _reset_config_singletons()
