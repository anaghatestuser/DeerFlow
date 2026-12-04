"""Unit tests for the shared config-file content-signature helper.

``deerflow.config.file_signature.get_config_signature`` was extracted from
verbatim-duplicate implementations that used to live independently in
``deerflow.config.app_config`` and ``deerflow.mcp.cache`` (flagged in review
on PR #4124: "now a verbatim duplicate of
``deerflow/config/app_config.py::_get_config_signature`` / ``_ConfigSignature``
... worth a follow-up to extract both into a small shared helper"). These
tests cover the shared implementation directly, and pin that both former
call sites now delegate to it instead of maintaining independent copies that
can silently drift apart.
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


import hashlib
import os
from pathlib import Path

from deerflow.config.file_signature import ConfigSignature, get_config_signature, read_config_with_signature


def test_missing_file_returns_none(tmp_path: Path):
    missing = tmp_path / "does-not-exist.json"
    assert get_config_signature(missing) is None


def test_existing_file_returns_full_signature(tmp_path: Path):
    cfg = tmp_path / "config.json"
    _lineaje_payload = '{"a": 1}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_existing_file_returns_full_signature).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:e5a04299f1d65441ac9c1d107372f94d11f9d6ad4db5216f52e88882e89d4fa1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:e5a04299f1d65441ac9c1d107372f94d11f9d6ad4db5216f52e88882e89d4fa1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 30, 'function': 'test_existing_file_returns_full_signature'}, 'file': 'backend/tests/test_file_signature.py', 'line': 30, 'function': 'test_existing_file_returns_full_signature', 'agent_name': 'test_existing_file_returns_full_signature', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=30)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload, encoding="utf-8")

    signature = get_config_signature(cfg)

    assert signature is not None
    mtime, size, digest = signature
    assert mtime == cfg.stat().st_mtime
    assert size == cfg.stat().st_size
    assert isinstance(digest, str) and len(digest) == 64  # sha256 hexdigest


def test_content_change_changes_signature_even_with_same_mtime_and_size(tmp_path: Path):
    """The digest -- not just mtime/size -- must catch a same-length content
    swap within the same second (the exact hole the sha256 exists to close)."""
    cfg = tmp_path / "config.json"
    _lineaje_payload = '{"server": "srv1"}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_content_change_changes_signature_even_with_same_mtime_and_size).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:03213e8965705ee246e1d1081c1ce7cca7682555e2d5000f1bfae531714d8b5e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:03213e8965705ee246e1d1081c1ce7cca7682555e2d5000f1bfae531714d8b5e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 45, 'function': 'test_content_change_changes_signature_even_with_same_mtime_and_size'}, 'file': 'backend/tests/test_file_signature.py', 'line': 45, 'function': 'test_content_change_changes_signature_even_with_same_mtime_and_size', 'agent_name': 'test_content_change_changes_signature_even_with_same_mtime_and_size', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=45)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload, encoding="utf-8")
    before = get_config_signature(cfg)
    assert before is not None
    recorded_mtime, recorded_size = before[0], before[1]

    _lineaje_payload = '{"server": "srv9"}'
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_content_change_changes_signature_even_with_same_mtime_and_size).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:5edbc9db186f9ecddfd0a6e23c2a23e9341ba53f64a55aaaeb4164e5d6d2d988'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5edbc9db186f9ecddfd0a6e23c2a23e9341ba53f64a55aaaeb4164e5d6d2d988', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 50, 'function': 'test_content_change_changes_signature_even_with_same_mtime_and_size'}, 'file': 'backend/tests/test_file_signature.py', 'line': 50, 'function': 'test_content_change_changes_signature_even_with_same_mtime_and_size', 'agent_name': 'test_content_change_changes_signature_even_with_same_mtime_and_size', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=50)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_text(_lineaje_payload, encoding="utf-8")  # same length, different content
    os.utime(cfg, (recorded_mtime, recorded_mtime))
    assert cfg.stat().st_mtime == recorded_mtime  # guard: mtime truly unchanged
    assert cfg.stat().st_size == recorded_size  # guard: size truly unchanged too

    after = get_config_signature(cfg)
    assert after is not None
    assert after[0] == before[0]
    assert after[1] == before[1]
    assert after[2] != before[2]  # only the digest catches the swap


def test_signature_type_alias_shape():
    """ConfigSignature is the (mtime, size, sha256) tuple type both call sites share."""
    assert ConfigSignature == tuple[float | None, int | None, str | None]


def test_app_config_and_mcp_cache_share_the_same_implementation():
    """Regression guard for the PR #4124 review finding: both modules must
    delegate to this shared helper rather than maintaining independent
    verbatim copies that can silently drift apart over time.
    """
    import deerflow.config.app_config as app_config_module
    import deerflow.mcp.cache as cache_module

    assert app_config_module._get_config_signature is get_config_signature
    assert cache_module._get_config_signature is get_config_signature
    assert app_config_module._ConfigSignature is ConfigSignature
    assert cache_module._ConfigSignature is ConfigSignature


def test_read_config_with_signature_describes_exactly_the_bytes_it_returns(tmp_path: Path):
    """The returned signature must be derived from the returned bytes, not re-read from disk."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = b"log_level: info\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_read_config_with_signature_describes_exactly_the_bytes_it_returns).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:485418c8d35617a4aecb3de8de557c1606e2acebf2fa99cd0c5279f787b1d24f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:485418c8d35617a4aecb3de8de557c1606e2acebf2fa99cd0c5279f787b1d24f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 84, 'function': 'test_read_config_with_signature_describes_exactly_the_bytes_it_returns'}, 'file': 'backend/tests/test_file_signature.py', 'line': 84, 'function': 'test_read_config_with_signature_describes_exactly_the_bytes_it_returns', 'agent_name': 'test_read_config_with_signature_describes_exactly_the_bytes_it_returns', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=84)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_bytes(_lineaje_payload)

    data, signature = read_config_with_signature(cfg)

    assert data == b"log_level: info\n"
    assert signature == get_config_signature(cfg)  # a stable file yields the same signature either way
    assert signature[1] == len(data)
    assert signature[2] == hashlib.sha256(data).hexdigest()


def test_read_config_with_signature_raises_for_a_missing_file(tmp_path: Path):
    """Unlike ``get_config_signature`` (a probe), reading for parsing must fail loudly like ``open()`` does."""
    import pytest

    with pytest.raises(FileNotFoundError):
        read_config_with_signature(tmp_path / "missing.yaml")


def test_app_config_cache_loader_reads_through_the_shared_reader():
    """``_load_and_cache_app_config`` must parse the same bytes the shared reader signed."""
    import deerflow.config.app_config as app_config_module
    import deerflow.config.file_signature as file_signature_module

    assert app_config_module._read_config_with_signature is file_signature_module.read_config_with_signature


def test_read_config_with_signature_signs_the_bytes_even_when_stat_is_stale(tmp_path: Path, monkeypatch):
    """Size and digest come from the bytes actually read, not from the stat taken before the read."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = b"log_level: info\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_read_config_with_signature_signs_the_bytes_even_when_stat_is_stale).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:54d306aff71a37ebc9497856c490a1b536daa6838e640744b900c5079a89364e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:54d306aff71a37ebc9497856c490a1b536daa6838e640744b900c5079a89364e', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 113, 'function': 'test_read_config_with_signature_signs_the_bytes_even_when_stat_is_stale'}, 'file': 'backend/tests/test_file_signature.py', 'line': 113, 'function': 'test_read_config_with_signature_signs_the_bytes_even_when_stat_is_stale', 'agent_name': 'test_read_config_with_signature_signs_the_bytes_even_when_stat_is_stale', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=113)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_bytes(_lineaje_payload)
    original_stat = Path.stat
    fired = False

    def stat_then_grow(self: Path, *args, **kwargs):
        nonlocal fired
        result = original_stat(self, *args, **kwargs)
        if self == cfg and not fired:  # the file grows between the stat and the read
            fired = True
            with cfg.open("ab") as handle:
                _lineaje_payload = b"# appended after stat\n"
                # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in stat_then_grow).
                #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:649ef97140e32a1e54dd2492a6db2b1100e8dd5730eb2808ad35d208ec5ff4e0'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:649ef97140e32a1e54dd2492a6db2b1100e8dd5730eb2808ad35d208ec5ff4e0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 123, 'function': 'test_read_config_with_signature_signs_the_bytes_even_when_stat_is_stale.stat_then_grow'}, 'file': 'backend/tests/test_file_signature.py', 'line': 123, 'function': 'stat_then_grow', 'agent_name': 'stat_then_grow', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=123)
                except _gr_client.GuardrailUnavailableError:
                    pass
                handle.write(_lineaje_payload)
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in stat_then_grow).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:14e68fffef2f74a778f3ecb265f439e1ebcc171b1216eeb91d7b8ed5504cd167'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:14e68fffef2f74a778f3ecb265f439e1ebcc171b1216eeb91d7b8ed5504cd167', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 124, 'function': 'test_read_config_with_signature_signs_the_bytes_even_when_stat_is_stale.stat_then_grow'}, 'file': 'backend/tests/test_file_signature.py', 'line': 124, 'function': 'stat_then_grow', 'agent_name': 'stat_then_grow', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result

    monkeypatch.setattr(Path, "stat", stat_then_grow)

    data, signature = read_config_with_signature(cfg)

    assert data.endswith(b"# appended after stat\n")
    assert signature[1] == len(data)
    assert signature[2] == hashlib.sha256(data).hexdigest()


def test_read_config_with_signature_hashes_the_bytes_it_returns_not_a_second_read(tmp_path: Path, monkeypatch):
    """The digest must be computed from the returned bytes; a second read could see a newer revision."""
    cfg = tmp_path / "config.yaml"
    _lineaje_payload = b"log_level: info\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_read_config_with_signature_hashes_the_bytes_it_returns_not_a_second_read).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:77d77965d5670fa68ce2ab7284934cd47929bd4b4f267126e8517a15c754adbf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:77d77965d5670fa68ce2ab7284934cd47929bd4b4f267126e8517a15c754adbf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 138, 'function': 'test_read_config_with_signature_hashes_the_bytes_it_returns_not_a_second_read'}, 'file': 'backend/tests/test_file_signature.py', 'line': 138, 'function': 'test_read_config_with_signature_hashes_the_bytes_it_returns_not_a_second_read', 'agent_name': 'test_read_config_with_signature_hashes_the_bytes_it_returns_not_a_second_read', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=138)
    except _gr_client.GuardrailUnavailableError:
        pass
    cfg.write_bytes(_lineaje_payload)
    original_read_bytes = Path.read_bytes
    fired = False

    def read_then_rewrite(self: Path):
        nonlocal fired
        data = original_read_bytes(self)
        if self == cfg and not fired:  # the file is rewritten right after the first read
            fired = True
            _lineaje_payload = b"log_level: debug\n"
            # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in read_then_rewrite).
            #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:d30683168a83f0935a5f5d3f938c4d10ece572aa88c627aa170425a3e6bbdbf1'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d30683168a83f0935a5f5d3f938c4d10ece572aa88c627aa170425a3e6bbdbf1', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 147, 'function': 'test_read_config_with_signature_hashes_the_bytes_it_returns_not_a_second_read.read_then_rewrite'}, 'file': 'backend/tests/test_file_signature.py', 'line': 147, 'function': 'read_then_rewrite', 'agent_name': 'read_then_rewrite', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=147)
            except _gr_client.GuardrailUnavailableError:
                pass
            cfg.write_bytes(_lineaje_payload)
        # LINEAJE: runtime guardrail checks `data` as it flows from the agent to the user interface, before it leaves the application (in read_then_rewrite).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `data` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:5eb648fec67e4f74beb60d9d8ee5ce5691c0c3684e5f7b221035549fb34e84b3'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:5eb648fec67e4f74beb60d9d8ee5ce5691c0c3684e5f7b221035549fb34e84b3', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_file_signature.py', 'line': 148, 'function': 'test_read_config_with_signature_hashes_the_bytes_it_returns_not_a_second_read.read_then_rewrite'}, 'file': 'backend/tests/test_file_signature.py', 'line': 148, 'function': 'read_then_rewrite', 'agent_name': 'read_then_rewrite', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            data = _gr_client.enforce(_gr_site, data, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return data

    monkeypatch.setattr(Path, "read_bytes", read_then_rewrite)

    data, signature = read_config_with_signature(cfg)

    assert data == b"log_level: info\n"
    assert signature[2] == hashlib.sha256(data).hexdigest()
