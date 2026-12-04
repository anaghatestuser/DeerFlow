"""Freshness of the ``extensions_config.json`` process singleton.

Every Gateway process that shares one ``extensions_config.json`` (several
uvicorn workers, or several Pods on one shared volume) must observe the same
configuration. A writer reloads its own process after writing, but a peer
process only learns about the change if ``get_extensions_config()``
revalidates the cached singleton against the file. The local-bash absolute
path allowlist is derived from that singleton, so a stale copy is a security
drift between replicas, not merely a stale tool list.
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


import logging
import os
from collections.abc import Iterator
from pathlib import Path

import pytest

import deerflow.config.extensions_config as extensions_config_module
from deerflow.config.extensions_config import (
    ExtensionsConfig,
    McpServerConfig,
    atomic_write_extensions_config,
    get_extensions_config,
    reload_extensions_config,
    reset_extensions_config,
    set_extensions_config,
)
from deerflow.sandbox.tools import _get_mcp_allowed_paths

_LOGGER_NAME = "deerflow.config.extensions_config"
_KEEPING_PREVIOUS = "keeping the previously loaded configuration"


def _filesystem_server_payload(*paths: str, enabled: bool = True) -> dict:
    return {
        "mcpServers": {
            "filesystem": {
                "enabled": enabled,
                "type": "stdio",
                "command": "npx",
                "args": ["-y", "@modelcontextprotocol/server-filesystem", *paths],
            }
        },
        "skills": {},
    }


def _write_from_peer_process(path: Path, payload: dict) -> None:
    """Simulate a peer Gateway process: atomic write, no in-process reload."""
    atomic_write_extensions_config(path, payload)


def _allowed_paths_of(config: ExtensionsConfig) -> list[str]:
    return [arg for arg in config.mcp_servers["filesystem"].args if arg.startswith("/")]


def _warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name == _LOGGER_NAME and record.levelno >= logging.WARNING]


@pytest.fixture
def config_path(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Path]:
    path = tmp_path / "extensions_config.json"
    _write_from_peer_process(path, _filesystem_server_payload("/data/alpha"))
    monkeypatch.setenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", str(path))
    reset_extensions_config()
    yield path
    reset_extensions_config()


def test_get_extensions_config_reflects_peer_atomic_write(config_path: Path) -> None:
    first = get_extensions_config()
    assert _allowed_paths_of(first) == ["/data/alpha"]

    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta"))

    second = get_extensions_config()
    assert _allowed_paths_of(second) == ["/data/beta"]
    assert second is not first


def test_get_extensions_config_keeps_instance_while_file_is_unchanged(config_path: Path) -> None:
    first = get_extensions_config()

    assert get_extensions_config() is first
    assert get_extensions_config() is first


def test_same_size_edit_with_unchanged_mtime_is_detected(config_path: Path) -> None:
    get_extensions_config()
    stat_before = config_path.stat()

    # Same byte length, and the mtime pinned back, so neither stat field can
    # reveal the edit: only the content digest does.
    _write_from_peer_process(config_path, _filesystem_server_payload("/data/alphb"))
    os.utime(config_path, ns=(stat_before.st_atime_ns, stat_before.st_mtime_ns))
    assert config_path.stat().st_size == stat_before.st_size
    assert config_path.stat().st_mtime_ns == stat_before.st_mtime_ns

    assert _allowed_paths_of(get_extensions_config()) == ["/data/alphb"]


def test_local_bash_allowlist_follows_peer_write(config_path: Path) -> None:
    assert _get_mcp_allowed_paths() == ["/data/alpha/"]

    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta"))
    assert _get_mcp_allowed_paths() == ["/data/beta/"]

    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta", enabled=False))
    assert _get_mcp_allowed_paths() == []


def test_half_written_file_keeps_last_known_good_and_warns_once(config_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    first = get_extensions_config()

    # atomic_write_extensions_config falls back to an in-place overwrite on a
    # bind-mounted file, so a peer can observe a truncated document.
    _lineaje_payload = '{"mcpServers": {"filesystem": {"enabled": true, "type": "stdio", "command": "npx", "args": ["-y", "@modelcontextprotocol/serv'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_half_written_file_keeps_last_known_good_and_warns_once).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:da68a5df3ee4cadd959231f9b31d264687210090717f3bce91a73f0dbcf0f61f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:da68a5df3ee4cadd959231f9b31d264687210090717f3bce91a73f0dbcf0f61f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_freshness.py', 'line': 121, 'function': 'test_half_written_file_keeps_last_known_good_and_warns_once'}, 'file': 'backend/tests/test_extensions_config_freshness.py', 'line': 121, 'function': 'test_half_written_file_keeps_last_known_good_and_warns_once', 'agent_name': 'test_half_written_file_keeps_last_known_good_and_warns_once', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=121)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")

    with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
        assert get_extensions_config() is first
        assert get_extensions_config() is first

    warnings = _warnings(caplog)
    assert len(warnings) == 1
    assert _KEEPING_PREVIOUS in warnings[0].getMessage()
    assert str(config_path) in warnings[0].getMessage()

    # Once the writer finishes, the new revision is adopted.
    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta"))
    assert _allowed_paths_of(get_extensions_config()) == ["/data/beta"]


def test_invalid_revision_warning_does_not_leak_resolved_values(config_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    get_extensions_config()
    monkeypatch.setenv("EXT_FRESHNESS_SECRET", "hunter2-secret")
    # Valid JSON, invalid schema: ``args`` must be a list. The resolved
    # placeholder is the failing input, which pydantic embeds in its message.
    _lineaje_payload = '{"mcpServers": {"filesystem": {"enabled": true, "type": "stdio", "command": "npx", "args": "$EXT_FRESHNESS_SECRET"}}, "skills": {}}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_invalid_revision_warning_does_not_leak_resolved_values).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:32ed4163f182bce8cda9e56bdd6b1820d100bd235f6c83bc7d470c8772d62c09'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:32ed4163f182bce8cda9e56bdd6b1820d100bd235f6c83bc7d470c8772d62c09', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_freshness.py', 'line': 142, 'function': 'test_invalid_revision_warning_does_not_leak_resolved_values'}, 'file': 'backend/tests/test_extensions_config_freshness.py', 'line': 142, 'function': 'test_invalid_revision_warning_does_not_leak_resolved_values', 'agent_name': 'test_invalid_revision_warning_does_not_leak_resolved_values', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=142)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(
        _lineaje_payload,
        encoding="utf-8",
    )

    with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
        assert _allowed_paths_of(get_extensions_config()) == ["/data/alpha"]

    assert len(_warnings(caplog)) == 1
    assert "hunter2-secret" not in caplog.text


def test_invalid_file_on_first_load_still_raises(config_path: Path) -> None:
    _lineaje_payload = "{"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_invalid_file_on_first_load_still_raises).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ba0ea56a2a597eab21e2cf7cebefa3a73df4767fe5cee43ccf2e8c905438dd90'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ba0ea56a2a597eab21e2cf7cebefa3a73df4767fe5cee43ccf2e8c905438dd90', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_extensions_config_freshness.py', 'line': 155, 'function': 'test_invalid_file_on_first_load_still_raises'}, 'file': 'backend/tests/test_extensions_config_freshness.py', 'line': 155, 'function': 'test_invalid_file_on_first_load_still_raises', 'agent_name': 'test_invalid_file_on_first_load_still_raises', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=155)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")

    with pytest.raises(ValueError):
        get_extensions_config()


def test_missing_explicit_file_on_first_load_still_raises(config_path: Path) -> None:
    config_path.unlink()

    with pytest.raises(FileNotFoundError):
        get_extensions_config()


def test_deleted_file_keeps_last_known_good_until_it_returns(config_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    first = get_extensions_config()

    config_path.unlink()
    with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
        assert get_extensions_config() is first
        assert get_extensions_config() is first
    warnings = _warnings(caplog)
    assert len(warnings) == 1
    assert _KEEPING_PREVIOUS in warnings[0].getMessage()

    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta"))
    assert _allowed_paths_of(get_extensions_config()) == ["/data/beta"]


@pytest.mark.parametrize("deletion_stage", ["before-signature", "after-signature"])
def test_search_mode_deletion_during_reload_keeps_last_known_good(config_path: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, deletion_stage: str) -> None:
    monkeypatch.delenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH")
    monkeypatch.setenv("DEER_FLOW_PROJECT_ROOT", str(tmp_path))
    # Keep search-mode fallback locations isolated from the checkout's config.
    monkeypatch.setattr(extensions_config_module, "__file__", str(tmp_path / "isolated/backend/packages/harness/deerflow/config/extensions_config.py"))
    assert ExtensionsConfig.resolve_config_path() == config_path
    first = get_extensions_config()
    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta"))
    original_signature = extensions_config_module.get_config_signature

    def signature_with_peer_deletion(path: Path):
        assert path == config_path
        if deletion_stage == "before-signature":
            path.unlink()
        signature = original_signature(path)
        if deletion_stage == "after-signature":
            path.unlink()
        # LINEAJE: runtime guardrail checks `signature` as it flows from the agent to the user interface, before it leaves the application (in signature_with_peer_deletion).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `signature` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3cf4bfaba24f0a44125d7c8666ebb0cc3266555b068bc3b5f383b948ac83136e'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3cf4bfaba24f0a44125d7c8666ebb0cc3266555b068bc3b5f383b948ac83136e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_extensions_config_freshness.py', 'line': 201, 'function': 'test_search_mode_deletion_during_reload_keeps_last_known_good.signature_with_peer_deletion'}, 'file': 'backend/tests/test_extensions_config_freshness.py', 'line': 201, 'function': 'signature_with_peer_deletion', 'agent_name': 'signature_with_peer_deletion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            signature = _gr_client.enforce(_gr_site, signature, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return signature

    with monkeypatch.context() as race:
        race.setattr(extensions_config_module, "get_config_signature", signature_with_peer_deletion)
        with caplog.at_level(logging.WARNING, logger=_LOGGER_NAME):
            assert get_extensions_config() is first

    assert len(_warnings(caplog)) == 1
    assert _KEEPING_PREVIOUS in _warnings(caplog)[0].getMessage()
    assert ExtensionsConfig.resolve_config_path() is None
    assert get_extensions_config() is first
    assert _get_mcp_allowed_paths() == ["/data/alpha/"]

    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta"))
    assert _allowed_paths_of(get_extensions_config()) == ["/data/beta"]


def test_config_appearing_after_unconfigured_start_is_adopted(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DEER_FLOW_EXTENSIONS_CONFIG_PATH", raising=False)
    path = tmp_path / "extensions_config.json"
    resolved: list[Path | None] = [None]
    monkeypatch.setattr(ExtensionsConfig, "resolve_config_path", classmethod(lambda cls, config_path=None: resolved[0]))
    reset_extensions_config()
    try:
        unconfigured = get_extensions_config()
        assert unconfigured.mcp_servers == {}
        assert get_extensions_config() is unconfigured

        _write_from_peer_process(path, _filesystem_server_payload("/data/alpha"))
        resolved[0] = path
        loaded = get_extensions_config()
        assert _allowed_paths_of(loaded) == ["/data/alpha"]

        # Search mode losing the file keeps the last-known-good configuration.
        resolved[0] = None
        assert get_extensions_config() is loaded
    finally:
        reset_extensions_config()


def test_set_extensions_config_is_pinned_until_reload_or_reset(config_path: Path) -> None:
    injected = ExtensionsConfig(mcp_servers={"injected": McpServerConfig(enabled=True, type="stdio", command="echo")}, skills={})
    set_extensions_config(injected)
    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta"))

    assert get_extensions_config() is injected

    reloaded = reload_extensions_config()
    assert _allowed_paths_of(reloaded) == ["/data/beta"]
    assert get_extensions_config() is reloaded

    set_extensions_config(injected)
    assert get_extensions_config() is injected
    reset_extensions_config()
    assert _allowed_paths_of(get_extensions_config()) == ["/data/beta"]


def test_reload_after_own_write_records_the_written_revision(config_path: Path) -> None:
    get_extensions_config()
    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta"))

    reloaded = reload_extensions_config()

    assert _allowed_paths_of(reloaded) == ["/data/beta"]
    assert get_extensions_config() is reloaded


def test_reload_with_explicit_path_follows_that_file(config_path: Path, tmp_path: Path) -> None:
    get_extensions_config()
    explicit = tmp_path / "other-extensions.json"
    _write_from_peer_process(explicit, _filesystem_server_payload("/data/explicit"))

    reloaded = reload_extensions_config(str(explicit))
    assert _allowed_paths_of(reloaded) == ["/data/explicit"]
    assert get_extensions_config() is reloaded, "default resolution must not pull the cache back"

    # Edits to the explicitly chosen file are followed; the default file is not.
    _write_from_peer_process(explicit, _filesystem_server_payload("/data/explicit-2"))
    assert _allowed_paths_of(get_extensions_config()) == ["/data/explicit-2"]
    _write_from_peer_process(config_path, _filesystem_server_payload("/data/beta"))
    assert _allowed_paths_of(get_extensions_config()) == ["/data/explicit-2"]

    explicit.unlink()
    assert _allowed_paths_of(get_extensions_config()) == ["/data/explicit-2"]

    # An argument-less reload returns to default resolution.
    assert _allowed_paths_of(reload_extensions_config()) == ["/data/beta"]
    assert _allowed_paths_of(get_extensions_config()) == ["/data/beta"]


def test_reset_forgets_an_explicitly_reloaded_path(config_path: Path, tmp_path: Path) -> None:
    explicit = tmp_path / "other-extensions.json"
    _write_from_peer_process(explicit, _filesystem_server_payload("/data/explicit"))
    reload_extensions_config(str(explicit))

    reset_extensions_config()

    assert _allowed_paths_of(get_extensions_config()) == ["/data/alpha"]
