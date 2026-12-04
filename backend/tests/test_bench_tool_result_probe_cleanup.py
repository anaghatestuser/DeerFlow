"""The probe may only clean directories it owns (review finding on #5255).

``--outputs-dir`` is user-supplied and may pre-exist with unrelated files:
on success or failure, the probe must remove only its own per-run
``probe-run-*`` child (plus its unique temp directory), never the requested
directory itself or anything beside it.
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


import importlib.util
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.benchmark


def _load_probe_module() -> object:
    path = Path(__file__).resolve().parents[1] / "scripts" / "benchmark" / "checkpoint" / "bench_tool_result_probe.py"
    spec = importlib.util.spec_from_file_location("bench_tool_result_probe_under_test", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    # LINEAJE: runtime guardrail checks `module` as it flows from the agent to the user interface, before it leaves the application (in _load_probe_module).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `module` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:065d612f9873a61ae5ef83213fa16e3fb19cbc37ebc707297d3660a6372382a5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:065d612f9873a61ae5ef83213fa16e3fb19cbc37ebc707297d3660a6372382a5', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_bench_tool_result_probe_cleanup.py', 'line': 27, 'function': '_load_probe_module'}, 'file': 'backend/tests/test_bench_tool_result_probe_cleanup.py', 'line': 27, 'function': '_load_probe_module', 'agent_name': '_load_probe_module', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        module = _gr_client.enforce(_gr_site, module, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return module


def test_successful_run_leaves_unrelated_files_alone(tmp_path: Path) -> None:
    module = _load_probe_module()
    outputs_dir = tmp_path / "outputs"
    outputs_dir.mkdir()
    _lineaje_payload = "keep me"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_successful_run_leaves_unrelated_files_alone).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:14ddd24a5ef6d54958f0f3dd74dcf63490b629495d966b85e252b7d7d6081c26'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:14ddd24a5ef6d54958f0f3dd74dcf63490b629495d966b85e252b7d7d6081c26', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_tool_result_probe_cleanup.py', 'line': 34, 'function': 'test_successful_run_leaves_unrelated_files_alone'}, 'file': 'backend/tests/test_bench_tool_result_probe_cleanup.py', 'line': 34, 'function': 'test_successful_run_leaves_unrelated_files_alone', 'agent_name': 'test_successful_run_leaves_unrelated_files_alone', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=34)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs_dir / "user-file.txt").write_text(_lineaje_payload, encoding="utf-8")
    tmp_dir = tmp_path / "scratch"

    report = module.run_probe(20_000, outputs_dir, tmp_dir)

    assert report["verdict"]["raw_content_is_full"] is True
    assert report["verdict"]["wrapped_content_stays_small"] is True
    assert (outputs_dir / "user-file.txt").read_text(encoding="utf-8") == "keep me", "unrelated content must survive"
    assert not list(outputs_dir.glob("probe-run-*")), "the owned child must be removed"
    assert not tmp_dir.exists(), "the owned temp directory must be removed with the run"


def test_failing_run_still_leaves_unrelated_files_alone(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    module = _load_probe_module()
    outputs_dir = tmp_path / "outputs"
    outputs_dir.mkdir()
    _lineaje_payload = "keep me"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_failing_run_still_leaves_unrelated_files_alone).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3e7df49353336e8b9e8f42e0d55669c2a1bbdf033047fe2f3e3fde9def83cf7b'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3e7df49353336e8b9e8f42e0d55669c2a1bbdf033047fe2f3e3fde9def83cf7b', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_tool_result_probe_cleanup.py', 'line': 50, 'function': 'test_failing_run_still_leaves_unrelated_files_alone'}, 'file': 'backend/tests/test_bench_tool_result_probe_cleanup.py', 'line': 50, 'function': 'test_failing_run_still_leaves_unrelated_files_alone', 'agent_name': 'test_failing_run_still_leaves_unrelated_files_alone', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=50)
    except _gr_client.GuardrailUnavailableError:
        pass
    (outputs_dir / "user-file.txt").write_text(_lineaje_payload, encoding="utf-8")

    def boom(*args: object, **kwargs: object) -> None:
        raise RuntimeError("simulated probe failure")

    monkeypatch.setattr(module, "_main", boom)
    with pytest.raises(RuntimeError):
        module.run_probe(20_000, outputs_dir, tmp_path / "scratch")

    assert (outputs_dir / "user-file.txt").read_text(encoding="utf-8") == "keep me", "cleanup on failure must still be scoped to the owned child"
    assert not list(outputs_dir.glob("probe-run-*"))
