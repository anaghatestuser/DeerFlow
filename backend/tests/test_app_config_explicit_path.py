"""Explicit ``reload_app_config(config_path)`` must pin that file for later reads.

Mirrors the ``_extensions_config_source`` contract: once an explicit path is
reloaded, ``get_app_config()`` (and therefore ``DeerFlowClient(config_path=...)``)
must keep following that file instead of ambient default resolution.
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


import threading
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
import yaml

import deerflow.config.app_config as app_config_module
from deerflow.client import DeerFlowClient
from deerflow.config.acp_config import load_acp_config_from_dict
from deerflow.config.agents_api_config import load_agents_api_config_from_dict
from deerflow.config.app_config import (
    AppConfig,
    get_app_config,
    reload_app_config,
    reset_app_config,
    set_app_config,
)
from deerflow.config.checkpointer_config import load_checkpointer_config_from_dict
from deerflow.config.extensions_config import reset_extensions_config
from deerflow.config.guardrails_config import load_guardrails_config_from_dict
from deerflow.config.memory_config import load_memory_config_from_dict
from deerflow.config.stream_bridge_config import load_stream_bridge_config_from_dict
from deerflow.config.subagents_config import load_subagents_config_from_dict
from deerflow.config.summarization_config import load_summarization_config_from_dict
from deerflow.config.title_config import load_title_config_from_dict
from deerflow.config.tool_search_config import load_tool_search_config_from_dict
from deerflow.runtime.checkpointer import reset_checkpointer
from deerflow.runtime.store import reset_store
from deerflow.storage import reset_blob_store


def _reset_singletons() -> None:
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
    reset_blob_store()
    reset_app_config()


def _write_config(path: Path, *, model_name: str) -> None:
    _lineaje_payload = (yaml.safe_dump(
            {
                "sandbox": {"use": "deerflow.sandbox.local:LocalSandboxProvider"},
                "models": [
                    {
                        "name": model_name,
                        "use": "langchain_openai:ChatOpenAI",
                        "model": "gpt-test",
                    }
                ],
            }
        ))
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e971b60776734954335a26716bc7f23f01bb601b26e07972a9b92fa754c5270f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e971b60776734954335a26716bc7f23f01bb601b26e07972a9b92fa754c5270f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_app_config_explicit_path.py', 'line': 61, 'function': '_write_config'}, 'file': 'backend/tests/test_app_config_explicit_path.py', 'line': 61, 'function': '_write_config', 'agent_name': '_write_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=61)
    except _gr_client.GuardrailUnavailableError:
        pass
    path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )


def _model_names(config: AppConfig) -> list[str]:
    return [model.name for model in config.models]


@pytest.fixture
def isolated_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Point ambient resolution at an empty tmp project root (no config.yaml)."""
    monkeypatch.delenv("DEER_FLOW_CONFIG_PATH", raising=False)
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path))
    # Avoid legacy monorepo candidates finding the checkout's config.yaml.
    monkeypatch.setattr(
        app_config_module,
        "_legacy_config_candidates",
        lambda: (),
    )
    _reset_singletons()
    yield tmp_path
    _reset_singletons()


def test_get_app_config_follows_explicit_reload_without_ambient(isolated_project: Path) -> None:
    custom = isolated_project / "custom" / "config.yaml"
    custom.parent.mkdir()
    _write_config(custom, model_name="custom-model")

    reload_app_config(str(custom))
    cfg = get_app_config()
    assert _model_names(cfg) == ["custom-model"]


def test_client_config_path_overrides_sibling_default(isolated_project: Path) -> None:
    _write_config(isolated_project / "config.yaml", model_name="default-model")
    custom = isolated_project / "custom.yaml"
    _write_config(custom, model_name="custom-model")

    client = DeerFlowClient(config_path=str(custom))
    assert _model_names(client._app_config) == ["custom-model"]
    assert _model_names(get_app_config()) == ["custom-model"]


def test_client_config_path_works_with_no_default_config(isolated_project: Path) -> None:
    custom = isolated_project / "only-custom.yaml"
    _write_config(custom, model_name="custom-model")

    client = DeerFlowClient(config_path=str(custom))
    assert _model_names(client._app_config) == ["custom-model"]
    assert _model_names(get_app_config()) == ["custom-model"]


def test_explicit_pin_revalidates_edits_and_clears_on_reset(isolated_project: Path) -> None:
    custom = isolated_project / "pinned.yaml"
    _write_config(custom, model_name="first-model")
    reload_app_config(str(custom))
    assert _model_names(get_app_config()) == ["first-model"]

    _write_config(custom, model_name="edited-model")
    assert _model_names(get_app_config()) == ["edited-model"]

    other = isolated_project / "other.yaml"
    _write_config(other, model_name="other-model")
    reload_app_config(str(other))
    assert _model_names(get_app_config()) == ["other-model"]
    assert app_config_module._app_config_source == str(other)

    # Failed reload keeps the prior pin.
    missing = isolated_project / "missing.yaml"
    with pytest.raises(FileNotFoundError):
        reload_app_config(str(missing))
    assert app_config_module._app_config_source == str(other)
    assert _model_names(get_app_config()) == ["other-model"]

    # Argument-less reload clears the pin (and fails here: no ambient file).
    with pytest.raises(FileNotFoundError):
        reload_app_config()
    assert app_config_module._app_config_source is None

    # Re-pin, then reset clears.
    reload_app_config(str(custom))
    assert app_config_module._app_config_source == str(custom)
    reset_app_config()
    assert app_config_module._app_config_source is None

    # set_app_config clears the pin.
    reload_app_config(str(custom))
    injected = AppConfig.from_file(str(custom))
    set_app_config(injected)
    assert app_config_module._app_config_source is None
    assert get_app_config() is injected


@pytest.mark.parametrize("entrypoint", ["reload", "client"])
@pytest.mark.parametrize("has_decoy", [False, True])
def test_relative_explicit_pin_survives_working_directory_changes(isolated_project: Path, monkeypatch: pytest.MonkeyPatch, entrypoint: str, has_decoy: bool) -> None:
    custom = isolated_project / "custom" / "config.yaml"
    custom.parent.mkdir()
    _write_config(custom, model_name="original-model")
    elsewhere = isolated_project / "elsewhere"
    elsewhere.mkdir()
    if has_decoy:
        decoy = elsewhere / "custom" / "config.yaml"
        decoy.parent.mkdir()
        _write_config(decoy, model_name="decoy-model")
    monkeypatch.chdir(isolated_project)
    if entrypoint == "client":
        DeerFlowClient(config_path="custom/config.yaml")
    else:
        reload_app_config("custom/config.yaml")

    monkeypatch.chdir(elsewhere)

    assert _model_names(get_app_config()) == ["original-model"]
    assert app_config_module._app_config_source == str(custom)
    _write_config(custom, model_name="edited-model")
    assert _model_names(get_app_config()) == ["edited-model"]


@pytest.mark.parametrize("operation", ["get", "explicit-reload", "ambient-reload", "reset", "set"])
def test_explicit_reload_publishes_cache_and_pin_atomically(isolated_project: Path, monkeypatch: pytest.MonkeyPatch, operation: str) -> None:
    ambient = isolated_project / "config.yaml"
    first = isolated_project / "first.yaml"
    second = isolated_project / "second.yaml"
    third = isolated_project / "third.yaml"
    for path, name in [(ambient, "ambient-model"), (first, "first-model"), (second, "second-model"), (third, "third-model")]:
        _write_config(path, model_name=name)
    injected = AppConfig.from_file(str(third))
    reload_app_config(str(first))

    published = threading.Event()
    release = threading.Event()
    contender_reached = threading.Event()
    roles = threading.local()
    original_load = app_config_module._load_and_cache_app_config
    original_lock = getattr(app_config_module, "_app_config_lock", threading.RLock())

    class ObservedLock:
        def __enter__(self):
            if getattr(roles, "value", None) == "contender":
                contender_reached.set()
            return original_lock.__enter__()

        def __exit__(self, *args):
            return original_lock.__exit__(*args)

    def pause_after_cache_load(*args, **kwargs):
        loaded = original_load(*args, **kwargs)
        if getattr(roles, "value", None) == "writer":
            published.set()
            assert release.wait(10), "writer was not released"
        # LINEAJE: runtime guardrail checks `loaded` as it flows from the agent to the user interface, before it leaves the application (in pause_after_cache_load).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `loaded` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:eedf2a8a2ee62a8e4327bc0241c62a2bcdeabaa2b19f06742e3bd140ef0aa4b8'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:eedf2a8a2ee62a8e4327bc0241c62a2bcdeabaa2b19f06742e3bd140ef0aa4b8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_app_config_explicit_path.py', 'line': 226, 'function': 'test_explicit_reload_publishes_cache_and_pin_atomically.pause_after_cache_load'}, 'file': 'backend/tests/test_app_config_explicit_path.py', 'line': 226, 'function': 'pause_after_cache_load', 'agent_name': 'pause_after_cache_load', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            loaded = _gr_client.enforce(_gr_site, loaded, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return loaded

    def writer():
        roles.value = "writer"
        return reload_app_config(str(second))

    def contender():
        roles.value = "contender"
        try:
            if operation == "get":
                return get_app_config()
            if operation == "explicit-reload":
                return reload_app_config(str(third))
            if operation == "ambient-reload":
                return reload_app_config()
            if operation == "reset":
                return reset_app_config()
            return set_app_config(injected)
        finally:
            # Unfixed operations complete without a critical section. Observe that
            # boundary too, so the test reproduces the race without timing sleeps.
            contender_reached.set()

    monkeypatch.setattr(app_config_module, "_load_and_cache_app_config", pause_after_cache_load)
    monkeypatch.setattr(app_config_module, "_app_config_lock", ObservedLock(), raising=False)
    with ThreadPoolExecutor(max_workers=2) as pool:
        pending_writer = pool.submit(writer)
        try:
            assert published.wait(10), "writer did not publish its cache"
            pending_contender = pool.submit(contender)
            assert contender_reached.wait(10), "contender did not reach the cache operation"
        finally:
            release.set()
        assert _model_names(pending_writer.result(timeout=10)) == ["second-model"]
        contender_result = pending_contender.result(timeout=10)

    expected_source = {"get": str(second), "explicit-reload": str(third)}.get(operation)
    # LINEAJE: runtime guardrail checks `expected_source` as it flows from an external API to the agent, after the tool returns (in test_explicit_reload_publishes_cache_and_pin_atomically).
    #   Detected: this statement moves data from an external API to the agent with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `expected_source` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e7f10ec60aa5e97bb9e934ddb34e54fbe2b405d12abb8181c1ab29cab2420dbe'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e7f10ec60aa5e97bb9e934ddb34e54fbe2b405d12abb8181c1ab29cab2420dbe', phase='post_tool', boundary={'source': 'external_endpoint', 'sink': 'agent_message'}, fail_mode='ALLOW_WITH_AUDIT', source_type='api', destination_type='agent', components={'invocation': {'file': 'backend/tests/test_app_config_explicit_path.py', 'line': 262, 'function': 'test_explicit_reload_publishes_cache_and_pin_atomically'}, 'file': 'backend/tests/test_app_config_explicit_path.py', 'line': 262, 'function': 'test_explicit_reload_publishes_cache_and_pin_atomically', 'agent_name': 'test_explicit_reload_publishes_cache_and_pin_atomically', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        expected_source = _gr_client.enforce(_gr_site, expected_source, content_type='application/json', variable_name='expected_source', source_file=__file__, before_line=262)
    except _gr_client.GuardrailUnavailableError:
        pass
    assert app_config_module._app_config_source == expected_source
    if operation == "get":
        assert _model_names(contender_result) == ["second-model"]
    if operation == "set":
        assert get_app_config() is injected
    if operation == "reset":
        assert app_config_module._app_config is None
    expected_model = {
        "get": "second-model",
        "explicit-reload": "third-model",
        "ambient-reload": "ambient-model",
        "reset": "ambient-model",
        "set": "third-model",
    }[operation]
    if operation != "reset":
        assert _model_names(app_config_module._app_config) == [expected_model]
    assert _model_names(get_app_config()) == [expected_model]
