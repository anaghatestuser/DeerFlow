"""Live tests for the boxd sandbox provider against real boxd machines.

Skipped unless explicitly enabled; they create and delete real machines:

    DEER_FLOW_RUN_LIVE_TESTS=1 BOXD_API_KEY=... PYTHONPATH=. uv run pytest tests/test_boxd_sandbox_live.py -v -s

Optional: ``BOXD_ORG``, ``BOXD_TEST_REGION`` (fra or nyc), ``BOXD_TEST_NAME_PREFIX``
(default ``deer-flow-test-``) and ``BOXD_TEST_LABELS`` (``key=value,key=value``).
The module shares one provider; its shutdown deletes every machine the tests
created and checks that each one is gone.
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
import time
import types
from pathlib import Path

import pytest

pytestmark = pytest.mark.live

_skip_reason = None
if os.environ.get("CI"):
    _skip_reason = "Live tests skipped in CI"
elif os.environ.get("DEER_FLOW_RUN_LIVE_TESTS") != "1":
    _skip_reason = "Set DEER_FLOW_RUN_LIVE_TESTS=1 to run live tests with real external APIs"
elif not os.environ.get("BOXD_API_KEY"):
    _skip_reason = "Set BOXD_API_KEY to run the boxd live tests"
if _skip_reason:
    pytest.skip(_skip_reason, allow_module_level=True)

pytest.importorskip("boxd")

from deerflow.community.boxd_sandbox import BoxdSandboxProvider  # noqa: E402
from deerflow.config.paths import Paths  # noqa: E402

THREAD = "live-thread"
USER = "live-user"


def _labels() -> dict[str, str]:
    raw = os.environ.get("BOXD_TEST_LABELS", "")
    return dict(item.split("=", 1) for item in raw.split(",") if "=" in item)


@pytest.fixture(scope="module")
def live(tmp_path_factory: pytest.TempPathFactory):
    paths = Paths(base_dir=tmp_path_factory.mktemp("deer-flow-home"))
    sandbox_options = {
        "use": "deerflow.community.boxd_sandbox:BoxdSandboxProvider",
        "org": os.environ.get("BOXD_ORG"),
        "region": os.environ.get("BOXD_TEST_REGION", "fra"),
        "vcpu": 1,
        "name_prefix": os.environ.get("BOXD_TEST_NAME_PREFIX", "deer-flow-test-"),
        "labels": _labels(),
        "idle_timeout": 0,
        "environment": {"DEERFLOW_LIVE": "static"},
    }
    config = types.SimpleNamespace(sandbox=types.SimpleNamespace(**sandbox_options), skills=types.SimpleNamespace(container_path="/mnt/skills"))
    patch = pytest.MonkeyPatch()
    patch.setattr("deerflow.community.boxd_sandbox.boxd_sandbox_provider.get_app_config", lambda: config)
    patch.setattr("deerflow.config.paths.get_paths", lambda: paths)

    def no_shared_skills(*args, **kwargs):
        raise RuntimeError("shared skills are not part of this test")

    patch.setattr("deerflow.skills.storage.get_or_new_user_skill_storage", no_shared_skills)
    uploads = paths.sandbox_uploads_dir(THREAD, user_id=USER)
    uploads.mkdir(parents=True)
    _lineaje_payload = "a,b\n1,2\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in live).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:702979c7c6966869aa555123d18c97c0504e7d22157bdf3056e912b6bb2fa117'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:702979c7c6966869aa555123d18c97c0504e7d22157bdf3056e912b6bb2fa117', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 73, 'function': 'live'}, 'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 73, 'function': 'live', 'agent_name': 'live', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=73)
    except _gr_client.GuardrailUnavailableError:
        pass
    (uploads / "input.csv").write_text(_lineaje_payload)

    provider = BoxdSandboxProvider()
    started = time.monotonic()
    sandbox_id = provider.acquire(THREAD, user_id=USER)
    sandbox = provider.get(sandbox_id)
    _lineaje_payload = f"\nacquire (create, ready, bootstrap, restore): {time.monotonic() - started:.1f}s, machine {sandbox.machine_id}"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in live).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:386bd1b6b65b340ad1875d8191317648a54f8255fd453c1f2085cf7a473c252e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:386bd1b6b65b340ad1875d8191317648a54f8255fd453c1f2085cf7a473c252e', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 79, 'function': 'live'}, 'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 79, 'function': 'live', 'agent_name': 'live', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    machine_ids = {sandbox.machine_id}
    yield types.SimpleNamespace(provider=provider, paths=paths, sandbox_id=sandbox_id, machine_ids=machine_ids)

    client = provider._get_client()
    provider.shutdown()
    for machine_id in machine_ids:
        with pytest.raises(Exception) as excinfo:
            client.machines.get(machine_id, region=sandbox_options["region"])
        assert type(excinfo.value).__name__ == "NotFoundError"
        _lineaje_payload = f"machine {machine_id} deleted by shutdown"
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in no_shared_skills).
        #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:0041f9f80b9e95fb3e575a7c4efe53e95dca144941451647bd3c3f5e3577c282'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0041f9f80b9e95fb3e575a7c4efe53e95dca144941451647bd3c3f5e3577c282', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 89, 'function': 'live'}, 'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 89, 'function': 'no_shared_skills', 'agent_name': 'no_shared_skills', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        print(_lineaje_payload)
    patch.undo()


def _sandbox(live):
    return live.provider.get(live.sandbox_id)


def test_machine_is_isolated(live) -> None:
    client = live.provider._get_client()
    machine = client.machines.get(_sandbox(live).machine_id)
    assert machine.networking.isolated is True
    assert machine.labels["deer-flow-scope"] == live.sandbox_id


def test_restored_upload_is_visible(live) -> None:
    assert _sandbox(live).read_file("/mnt/user-data/uploads/input.csv") == "a,b\n1,2\n"


def test_exec_env_streams_and_exit_code(live) -> None:
    sandbox = _sandbox(live)
    started = time.monotonic()
    output = sandbox.execute_command('echo "$DEERFLOW_LIVE $REQUEST_TOKEN"; echo warn >&2; exit 3', env={"REQUEST_TOKEN": "per-call"})
    _lineaje_payload = f"exec: {time.monotonic() - started:.2f}s"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in test_exec_env_streams_and_exit_code).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dbfdd35aed951f120ec1de5b4410ab82a43956a6250f07751763dc7ef65c4db9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dbfdd35aed951f120ec1de5b4410ab82a43956a6250f07751763dc7ef65c4db9', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 112, 'function': 'test_exec_env_streams_and_exit_code'}, 'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 112, 'function': 'test_exec_env_streams_and_exit_code', 'agent_name': 'test_exec_env_streams_and_exit_code', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    assert output == "static per-call\n\nwarn\n\nExit Code: 3"
    assert sandbox.execute_command("cat") == "(no output)"  # stdin is closed


def test_timeout_keeps_partial_output(live) -> None:
    output = _sandbox(live).execute_command("echo before; sleep 30; echo after", timeout=2)
    assert output.startswith("before") and "after" not in output
    assert output.endswith("Exit Code: 124")


def test_background_process_survives_between_calls(live) -> None:
    sandbox = _sandbox(live)
    sandbox.execute_command("nohup sleep 300 >/dev/null 2>&1 & echo $! > /mnt/user-data/workspace/bg.pid")
    output = sandbox.execute_command("kill -0 $(cat /mnt/user-data/workspace/bg.pid) && echo alive")
    assert output.strip() == "alive"


def test_five_mib_round_trip(live) -> None:
    sandbox = _sandbox(live)
    data = os.urandom(5 * 1024 * 1024)
    started = time.monotonic()
    sandbox.update_file("/mnt/user-data/workspace/blob.bin", data)
    got = sandbox.download_file("/mnt/user-data/workspace/blob.bin")
    _lineaje_payload = f"5 MiB up + down: {time.monotonic() - started:.2f}s"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in test_five_mib_round_trip).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:3aa2f2924dfcfc7aadd6a3019f8ed262af34f83dbc727cd60809a64ea39ce3cb'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3aa2f2924dfcfc7aadd6a3019f8ed262af34f83dbc727cd60809a64ea39ce3cb', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 136, 'function': 'test_five_mib_round_trip'}, 'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 136, 'function': 'test_five_mib_round_trip', 'agent_name': 'test_five_mib_round_trip', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    assert hashlib.sha256(got).hexdigest() == hashlib.sha256(data).hexdigest()
    with pytest.raises(OSError):
        sandbox.download_file("/mnt/user-data/workspace/blob.bin", max_bytes=1024)


def test_write_append_and_read(live) -> None:
    sandbox = _sandbox(live)
    sandbox.write_file("/mnt/user-data/workspace/new/appended.txt", "first\n", append=True)
    sandbox.write_file("/mnt/user-data/workspace/new/appended.txt", "second\n", append=True)
    assert sandbox.read_file("/mnt/user-data/workspace/new/appended.txt") == "first\nsecond\n"
    assert sandbox.read_file("/mnt/user-data/workspace/new/appended.txt", start_line=2, end_line=2) == "second"
    assert sandbox.read_file("/mnt/user-data/workspace/missing.txt").startswith("Error:")


def test_search_tools(live) -> None:
    sandbox = _sandbox(live)
    sandbox.write_file("/mnt/user-data/workspace/src/report:2026.txt", "alpha\nneedle here\n")
    sandbox.write_file("/mnt/user-data/workspace/src/main.py", "needle = 1\n")
    matches, _ = sandbox.grep("/mnt/user-data/workspace/src", "needle")
    assert sorted((Path(m.path).name, m.line_number) for m in matches) == [("main.py", 1), ("report:2026.txt", 2)]
    found, _ = sandbox.glob("/mnt/user-data/workspace", "**/*.py")
    assert found == ["/mnt/user-data/workspace/src/main.py"]
    assert "/mnt/user-data/workspace/src/main.py" in sandbox.list_dir("/mnt/user-data/workspace")


def test_release_mirrors_outputs_and_reclaims_same_machine(live) -> None:
    sandbox = _sandbox(live)
    machine_id = sandbox.machine_id
    sandbox.execute_command("mkdir -p /mnt/user-data/outputs/charts && echo '# Report' > /mnt/user-data/outputs/report.md && printf png > /mnt/user-data/outputs/charts/a.png")
    live.provider.release(live.sandbox_id)
    outputs = live.paths.sandbox_outputs_dir(THREAD, user_id=USER)
    assert (outputs / "report.md").read_text() == "# Report\n"
    assert (outputs / "charts" / "a.png").read_bytes() == b"png"
    started = time.monotonic()
    assert live.provider.acquire(THREAD, user_id=USER) == live.sandbox_id
    _lineaje_payload = f"warm reclaim: {time.monotonic() - started:.2f}s"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in test_release_mirrors_outputs_and_reclaims_same_machine).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:4c245a9132a979349ac5430195423bfd8b20a1b8a051fa26a3cbcf73b9060852'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:4c245a9132a979349ac5430195423bfd8b20a1b8a051fa26a3cbcf73b9060852', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 172, 'function': 'test_release_mirrors_outputs_and_reclaims_same_machine'}, 'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 172, 'function': 'test_release_mirrors_outputs_and_reclaims_same_machine', 'agent_name': 'test_release_mirrors_outputs_and_reclaims_same_machine', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    assert _sandbox(live).machine_id == machine_id


def test_stopped_machine_is_started_on_next_call(live) -> None:
    sandbox = _sandbox(live)
    client = live.provider._get_client()
    client.machines.stop(sandbox.machine_id)
    started = time.monotonic()
    # A command that meets a stopped machine starts it but is not repeated.
    assert "run it again" in sandbox.execute_command("echo once >> /mnt/user-data/workspace/ran.txt")
    _lineaje_payload = f"start after stop: {time.monotonic() - started:.1f}s"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to the application log, before it is written to the log (in test_stopped_machine_is_started_on_next_call).
    #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:d6ab13d92c75c3d989b98c0aa2c133307e8a0578bb370dcd6ad801337baff35c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d6ab13d92c75c3d989b98c0aa2c133307e8a0578bb370dcd6ad801337baff35c', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 183, 'function': 'test_stopped_machine_is_started_on_next_call'}, 'file': 'backend/tests/test_boxd_sandbox_live.py', 'line': 183, 'function': 'test_stopped_machine_is_started_on_next_call', 'agent_name': 'test_stopped_machine_is_started_on_next_call', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    print(_lineaje_payload)
    assert sandbox.execute_command("cat /mnt/user-data/workspace/new/appended.txt") == "first\nsecond\n"
    assert sandbox.read_file("/mnt/user-data/workspace/ran.txt").startswith("Error:")
    client.machines.stop(sandbox.machine_id)
    # A file read is repeated once the machine runs again.
    assert sandbox.read_file("/mnt/user-data/workspace/new/appended.txt") == "first\nsecond\n"


def test_wrong_api_key_fails_clearly(live) -> None:
    from boxd import Boxd

    with pytest.raises(Exception) as excinfo:
        Boxd(api_key="not-a-real-key", region=os.environ.get("BOXD_TEST_REGION", "fra")).machines.get(_sandbox(live).machine_id)
    assert type(excinfo.value).__name__ == "AuthenticationError"
