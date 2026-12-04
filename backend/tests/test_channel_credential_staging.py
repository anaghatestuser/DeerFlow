"""Restart cleanup only owns stale, explicitly named credential staging files."""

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
import logging
import os
import time
from pathlib import Path
from unittest.mock import Mock

import pytest

from app.channels.message_bus import MessageBus
from app.channels.runtime_config_store import ChannelRuntimeConfigStore, SqlChannelRuntimeConfigStore
from app.channels.wechat import WechatChannel


def _age(path: Path, *, follow_symlinks: bool = True) -> None:
    old = time.time() - 2 * 24 * 60 * 60
    # The flag is only meaningful for the symlink aged in the POSIX-only block below,
    # where the mtime must land on the link itself rather than on its target. os.utime
    # raises NotImplementedError for it on Windows, so callers there never pass it.
    os.utime(path, (old, old), follow_symlinks=follow_symlinks)


def _load(kind: str, target: Path):
    if kind == "runtime":
        return ChannelRuntimeConfigStore(target).get_provider_config("slack")
    channel = WechatChannel(bus=MessageBus(), config={"state_dir": str(target.parent)})
    channel._load_state()
    return channel._auth_state


@pytest.mark.parametrize("kind", ["runtime", "wechat"])
@pytest.mark.parametrize("destination_exists", [True, False])
def test_restart_sweeps_crash_orphans_without_touching_other_state(tmp_path, monkeypatch, kind, destination_exists):
    target = tmp_path / ("runtime-config.json" if kind == "runtime" else "wechat-auth.json")
    if kind == "runtime":
        store = ChannelRuntimeConfigStore(target)

        def save(token):
            store._save({"slack": {"bot_token": token}})
    else:
        channel = WechatChannel(bus=MessageBus(), config={"state_dir": str(tmp_path)})

        def save(token):
            channel._save_auth_state(status="confirmed", bot_token=token)

    save("current-token")
    current_bytes = target.read_bytes()
    real_replace = Path.replace
    real_unlink = Path.unlink

    def fail_publish(path, destination):
        if destination == target:
            raise OSError("publication interrupted")
        return real_replace(path, destination)

    def fail_cleanup(path, *args, **kwargs):
        if path.suffix == ".tmp":
            raise PermissionError("cleanup interrupted")
        return real_unlink(path, *args, **kwargs)

    # Leave the same files a hard crash would leave, using the actual writers.
    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", fail_publish)
        patch.setattr(Path, "unlink", fail_cleanup)
        for token in ("orphan-token", "inflight-token"):
            if kind == "runtime":
                with pytest.raises(OSError, match="publication interrupted"):
                    save(token)
            else:
                save(token)
    staged = list(tmp_path.glob("*.tmp"))
    assert len(staged) == 2
    orphan, fresh = staged
    assert all(path.name.startswith(f".{target.name}.deerflow-") for path in staged)
    if os.name != "nt":
        assert all(path.stat().st_mode & 0o777 == 0o600 for path in staged)
    _age(orphan)
    recent = time.time() - 23 * 60 * 60
    os.utime(fresh, (recent, recent))

    # Even old generic tempfile names cannot be attributed to this store.
    retained = [tmp_path / name for name in ("backup.tmp", "tmpabcdefgh.tmp", ".other.json.deerflow-old.tmp")]
    for path in retained:
        _lineaje_payload = "unrelated"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in fail_cleanup).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:7b53d7f593303ba096887b8806c25bbe4b2f1bbaefa75aefa5faef30c56d8fb7'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7b53d7f593303ba096887b8806c25bbe4b2f1bbaefa75aefa5faef30c56d8fb7', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_channel_credential_staging.py', 'line': 88, 'function': 'test_restart_sweeps_crash_orphans_without_touching_other_state'}, 'file': 'backend/tests/test_channel_credential_staging.py', 'line': 88, 'function': 'fail_cleanup', 'agent_name': 'fail_cleanup', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=88)
        except _gr_client.GuardrailUnavailableError:
            pass
        path.write_text(_lineaje_payload, encoding="utf-8")
        _age(path)
    directory = tmp_path / f".{target.name}.deerflow-directory.tmp"
    directory.mkdir()
    _age(directory)
    downloads = tmp_path / "downloads"
    downloads.mkdir()
    nested = downloads / orphan.name
    _lineaje_payload = "attachment"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_restart_sweeps_crash_orphans_without_touching_other_state).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9e4169ec08326e7b0c26a93cfefffe652112e995eb7a610621058937a4560113'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e4169ec08326e7b0c26a93cfefffe652112e995eb7a610621058937a4560113', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_channel_credential_staging.py', 'line': 96, 'function': 'test_restart_sweeps_crash_orphans_without_touching_other_state'}, 'file': 'backend/tests/test_channel_credential_staging.py', 'line': 96, 'function': 'test_restart_sweeps_crash_orphans_without_touching_other_state', 'agent_name': 'test_restart_sweeps_crash_orphans_without_touching_other_state', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=96)
    except _gr_client.GuardrailUnavailableError:
        pass
    nested.write_text(_lineaje_payload, encoding="utf-8")
    _age(nested)
    if os.name != "nt":
        link = tmp_path / f".{target.name}.deerflow-symlink.tmp"
        link.symlink_to(retained[0])
        _age(link, follow_symlinks=False)
        retained.append(link)
    if not destination_exists:
        target.unlink()

    loaded = _load(kind, target)

    assert not orphan.exists()
    assert fresh.exists(), "a peer may still be writing a fresh staging file"
    assert all(path.exists() for path in retained)
    assert directory.is_dir()
    assert nested.read_text(encoding="utf-8") == "attachment"
    if destination_exists:
        assert target.read_bytes() == current_bytes
        config = loaded if kind == "wechat" else loaded or {}
        assert config["bot_token"] == "current-token"
    else:
        assert not target.exists()
        assert not loaded


@pytest.mark.parametrize("kind", ["runtime", "wechat"])
@pytest.mark.parametrize("broken_handler", [False, True])
def test_orphan_cleanup_failure_does_not_skip_other_files_or_loading(tmp_path, monkeypatch, caplog, kind, broken_handler):
    target = tmp_path / ("runtime-config.json" if kind == "runtime" else "wechat-auth.json")
    config = {"bot_token": "current-token"}
    _lineaje_payload = json.dumps({"slack": config} if kind == "runtime" else config)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_orphan_cleanup_failure_does_not_skip_other_files_or_loading).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:bce03429090a6ef95d75fdeb7a20077db8608c00bfabc8eced391e18b8965d2f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bce03429090a6ef95d75fdeb7a20077db8608c00bfabc8eced391e18b8965d2f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_channel_credential_staging.py', 'line': 127, 'function': 'test_orphan_cleanup_failure_does_not_skip_other_files_or_loading'}, 'file': 'backend/tests/test_channel_credential_staging.py', 'line': 127, 'function': 'test_orphan_cleanup_failure_does_not_skip_other_files_or_loading', 'agent_name': 'test_orphan_cleanup_failure_does_not_skip_other_files_or_loading', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=127)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    failed = tmp_path / f".{target.name}.deerflow-failed.tmp"
    other = tmp_path / f".{target.name}.deerflow-other.tmp"
    for path in (failed, other):
        _lineaje_payload = "stale-credential"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_orphan_cleanup_failure_does_not_skip_other_files_or_loading).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:fface5359a5f35affe27dd4109d4df4e15b42e3219d80792de093214b79c8aa1'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:fface5359a5f35affe27dd4109d4df4e15b42e3219d80792de093214b79c8aa1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_channel_credential_staging.py', 'line': 131, 'function': 'test_orphan_cleanup_failure_does_not_skip_other_files_or_loading'}, 'file': 'backend/tests/test_channel_credential_staging.py', 'line': 131, 'function': 'test_orphan_cleanup_failure_does_not_skip_other_files_or_loading', 'agent_name': 'test_orphan_cleanup_failure_does_not_skip_other_files_or_loading', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=131)
        except _gr_client.GuardrailUnavailableError:
            pass
        path.write_text(_lineaje_payload, encoding="utf-8")
        _age(path)
    real_unlink = Path.unlink
    failure = PermissionError("stale copy is locked")

    def fail_one_unlink(path, *args, **kwargs):
        if path == failed:
            raise failure
        return real_unlink(path, *args, **kwargs)

    logger = logging.getLogger("app.channels.credential_staging")
    handler = logging.FileHandler(tmp_path / "missing-log-directory" / "output.log", delay=True) if broken_handler else None
    if handler is not None:
        logger.addHandler(handler)
    try:
        with monkeypatch.context() as patch, caplog.at_level(logging.WARNING):
            patch.setattr(Path, "unlink", fail_one_unlink)
            assert _load(kind, target)["bot_token"] == "current-token"
    finally:
        if handler is not None:
            logger.removeHandler(handler)
            handler.close()

    assert failed.exists()
    assert not other.exists()
    if not broken_handler:
        records = [record for record in caplog.records if str(failed) in record.getMessage()]
        assert len(records) == 1
        assert records[0].exc_info[1] is failure


@pytest.mark.parametrize("kind", ["runtime", "wechat"])
def test_unreadable_staging_directory_does_not_prevent_loading_current_credentials(tmp_path, monkeypatch, kind):
    target = tmp_path / ("runtime-config.json" if kind == "runtime" else "wechat-auth.json")
    config = {"bot_token": "current-token"}
    _lineaje_payload = json.dumps({"slack": config} if kind == "runtime" else config)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_unreadable_staging_directory_does_not_prevent_loading_current_credentials).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:098b991565b393ad6732cab4b7854874967b472833ea26e5c8f366f2bf5ff1e4'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:098b991565b393ad6732cab4b7854874967b472833ea26e5c8f366f2bf5ff1e4', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_channel_credential_staging.py', 'line': 166, 'function': 'test_unreadable_staging_directory_does_not_prevent_loading_current_credentials'}, 'file': 'backend/tests/test_channel_credential_staging.py', 'line': 166, 'function': 'test_unreadable_staging_directory_does_not_prevent_loading_current_credentials', 'agent_name': 'test_unreadable_staging_directory_does_not_prevent_loading_current_credentials', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=166)
    except _gr_client.GuardrailUnavailableError:
        pass
    target.write_text(_lineaje_payload, encoding="utf-8")
    real_scandir = os.scandir

    def unreadable(path):
        if Path(path) == tmp_path:
            raise PermissionError("directory listing denied")
        return real_scandir(path)

    with monkeypatch.context() as patch:
        patch.setattr(os, "scandir", unreadable)
        assert _load(kind, target)["bot_token"] == "current-token"


def test_database_startup_sweeps_staging_even_after_the_legacy_file_was_removed(tmp_path):
    target = tmp_path / "runtime-config.json"
    orphan = tmp_path / f".{target.name}.deerflow-orphan.tmp"
    _lineaje_payload = "plaintext-credential"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_database_startup_sweeps_staging_even_after_the_legacy_file_was_removed).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f2236ffde989546de111ababaf35b44132238d71c10f4992ed19cf7ff346c4bf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f2236ffde989546de111ababaf35b44132238d71c10f4992ed19cf7ff346c4bf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_channel_credential_staging.py', 'line': 182, 'function': 'test_database_startup_sweeps_staging_even_after_the_legacy_file_was_removed'}, 'file': 'backend/tests/test_channel_credential_staging.py', 'line': 182, 'function': 'test_database_startup_sweeps_staging_even_after_the_legacy_file_was_removed', 'agent_name': 'test_database_startup_sweeps_staging_even_after_the_legacy_file_was_removed', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=182)
    except _gr_client.GuardrailUnavailableError:
        pass
    orphan.write_text(_lineaje_payload, encoding="utf-8")
    _age(orphan)
    repo = Mock()
    store = SqlChannelRuntimeConfigStore(repo, cipher=None, legacy_path=target)

    assert store.import_legacy_json() == 0

    assert not orphan.exists()
    repo.insert_missing.assert_not_called()
