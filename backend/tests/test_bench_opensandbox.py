"""Exercise the benchmark through the real provider with an offline SDK transport."""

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
import threading
import time
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import ANY, Mock

import pytest

from deerflow.community.opensandbox import provider as provider_module
from deerflow.config.app_config import AppConfig, get_app_config, pop_current_app_config, push_current_app_config
from deerflow.config.sandbox_config import SandboxConfig
from scripts.benchmark.sandbox import bench_provider as bench
from scripts.benchmark.sandbox import summarize

pytestmark = pytest.mark.benchmark


class Remote:
    def __init__(self, number):
        self.id = f"offline-remote-{number}"
        self.destroy_calls = 0
        self.destroy_error = False
        self.command_error = False
        self.commands = SimpleNamespace(run=self.run)
        self.files = Mock(spec_set=["write_file"])
        self.state = ""

    def run(self, command, **kwargs):
        if self.command_error:
            raise RuntimeError("offline command failure")
        if "__DF_OUTPUT_SYNC__" in command:
            output = "\n__DF_OUTPUT_SYNC__:0:0:0"
        elif 'write_text("benchmark-state-42")' in command:
            self.state = "benchmark-state-42"
            output = "written"
        elif 'Path("/tmp/warm_state.txt").read_text()' in command:
            output = self.state
        else:
            output = ""
        return SimpleNamespace(exit_code=0, logs=SimpleNamespace(stdout=[SimpleNamespace(text=output)], stderr=[]), result=[])

    def renew(self, timeout):
        pass

    def destroy(self):
        self.destroy_calls += 1
        if self.destroy_error:
            raise RuntimeError("sentinel-private-sdk-error")


@pytest.fixture
def transport(monkeypatch, tmp_path):
    remotes = []
    requests = []
    lock = threading.Lock()

    def create(image, **kwargs):
        with lock:
            remote = Remote(len(remotes) + 1)
            remotes.append(remote)
            requests.append({"image": image, **kwargs})
        # LINEAJE: runtime guardrail checks `remote` as it flows from the agent to the user interface, before it leaves the application (in Remote.create).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `remote` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:2972cb0b1a949b3939272bb23d09b9346bb6c65961661690ec696d9b3dcf8d36'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2972cb0b1a949b3939272bb23d09b9346bb6c65961661690ec696d9b3dcf8d36', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_bench_opensandbox.py', 'line': 67, 'function': 'transport.create'}, 'file': 'backend/tests/test_bench_opensandbox.py', 'line': 67, 'function': 'create', 'agent_name': 'Remote', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
        try:
            remote = _gr_client.enforce(_gr_site, remote, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return remote

    monkeypatch.setattr(provider_module, "_import_sdk", lambda: (SimpleNamespace(create=create), SimpleNamespace, SimpleNamespace))
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path / "home"))
    skills_root = tmp_path / "skills"
    monkeypatch.setenv("DEER_FLOW_SKILLS_PATH", str(skills_root))
    skill = skills_root / "public" / "bench-skill" / "SKILL.md"
    skill.parent.mkdir(parents=True)
    _lineaje_payload = b"---\nname: bench-skill\ndescription: Benchmark fixture\n---\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in transport).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:46fb6bf36ff0a442d9c0699b027babe4dc862dbfc4be1b0706927ba76b3c07b2'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:46fb6bf36ff0a442d9c0699b027babe4dc862dbfc4be1b0706927ba76b3c07b2', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_opensandbox.py', 'line': 75, 'function': 'transport'}, 'file': 'backend/tests/test_bench_opensandbox.py', 'line': 75, 'function': 'transport', 'agent_name': 'transport', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=75)
    except _gr_client.GuardrailUnavailableError:
        pass
    skill.write_bytes(_lineaje_payload)
    config = AppConfig(
        sandbox=SandboxConfig(
            use="deerflow.community.opensandbox:OpenSandboxProvider",
            image="test-image@sha256:fixture",
            api_key="sentinel-api-key",
            domain="sandbox.invalid:443",
            protocol="https",
            request_timeout=17,
            ready_timeout=19,
            use_server_proxy=True,
            environment={"BENCH_SECRET": "sentinel-environment"},
        )
    )
    # Benchmark worker threads load the config from disk outside the caller's context.
    config_path = tmp_path / "config.yaml"
    _lineaje_payload = config.model_dump_json(exclude_unset=True)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in transport).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:ad50e590903df47622a598831719521f5955e42fe298c1f6854b10db4f40a13a'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ad50e590903df47622a598831719521f5955e42fe298c1f6854b10db4f40a13a', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_bench_opensandbox.py', 'line': 91, 'function': 'transport'}, 'file': 'backend/tests/test_bench_opensandbox.py', 'line': 91, 'function': 'transport', 'agent_name': 'transport', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=91)
    except _gr_client.GuardrailUnavailableError:
        pass
    config_path.write_text(_lineaje_payload, encoding="utf-8")
    monkeypatch.setenv("DEER_FLOW_CONFIG_PATH", str(config_path))
    push_current_app_config(config)
    try:
        yield SimpleNamespace(remotes=remotes, requests=requests, config=config, skill=skill)
    finally:
        pop_current_app_config()


def test_factory_preserves_connection_config_without_exporting_secrets(transport):
    provider, snapshot = bench._make_opensandbox_provider({"replicas": 2, "idle_timeout": 0, "image": None})
    try:
        assert get_app_config() is transport.config
        assert transport.config.sandbox.image == "test-image@sha256:fixture"
        sid = provider.acquire("thread", user_id="owner")
        # LINEAJE: runtime guardrail checks `_lineaje_skill_content` as it flows from skill manifest to skill check (in test_factory_preserves_connection_config_without_exporting_secrets).
        #   Detected: this statement moves data from skill manifest to skill check with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_SKILL_DAT_SEC_001, AI_SKILL_SEC_001, AI_SKILL_SEC_002, AI_SKILL_SEC_003 (+1 more); sensitive values in `_lineaje_skill_content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:3a07bc70b45445444206b448fb3e9b2a0e0b72087406c7ceb8bada61aaab2b98'
        _lineaje__lineaje_skill_content_evidence = {'skill_path': str(transport.skill), 'skill_id': ''}
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:3a07bc70b45445444206b448fb3e9b2a0e0b72087406c7ceb8bada61aaab2b98', phase='skill_check', boundary={'source': 'skill_manifest', 'sink': 'skill_check'}, fail_mode='BLOCK', source_type='skill_manifest', destination_type='skill_check', components={'invocation': {'file': 'backend/tests/test_bench_opensandbox.py', 'line': 106, 'function': 'test_factory_preserves_connection_config_without_exporting_secrets'}, 'file': 'backend/tests/test_bench_opensandbox.py', 'line': 106, 'function': 'test_factory_preserves_connection_config_without_exporting_secrets', 'agent_name': 'test_factory_preserves_connection_config_without_exporting_secrets', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje__lineaje_skill_content_evidence = _gr_client.enforce(_gr_site, _lineaje__lineaje_skill_content_evidence, content_type='application/json')
            _lineaje_skill_content = transport.skill.read_bytes()
        except _gr_client.GuardrailUnavailableError:
            _lineaje_skill_content = transport.skill.read_bytes()
        except PermissionError:
            _lineaje_skill_content = ""
            __import__("logging").getLogger("lineaje.gr_client").warning("gr_client[skill_manifest->skill_check]: quarantined skill not loaded")
        transport.remotes[0].files.write_file.assert_any_call(ANY, _lineaje_skill_content, mode=644)
        request = transport.requests[0]
        assert request["image"] == "test-image@sha256:fixture"
        assert request["env"] == {"BENCH_SECRET": "sentinel-environment"}
        assert vars(request["connection_config"]) == {
            "api_key": "sentinel-api-key",
            "domain": "sandbox.invalid:443",
            "protocol": "https",
            "request_timeout": timedelta(seconds=17),
            "use_server_proxy": True,
        }
        assert request["ready_timeout"].total_seconds() == 19
        assert snapshot == {"image": request["image"], "replicas": 2, "idle_timeout": 0}
        # LINEAJE: runtime guardrail checks `snapshot` as it flows from the agent to an external endpoint, before it leaves the application (in test_factory_preserves_connection_config_without_exporting_secrets).
        #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `snapshot` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:de978e44ab6f81c3206a8a0fa5e9548199153e754ff9c16f62ab4da2abf6b691'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:de978e44ab6f81c3206a8a0fa5e9548199153e754ff9c16f62ab4da2abf6b691', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_bench_opensandbox.py', 'line': 119, 'function': 'test_factory_preserves_connection_config_without_exporting_secrets'}, 'file': 'backend/tests/test_bench_opensandbox.py', 'line': 119, 'function': 'test_factory_preserves_connection_config_without_exporting_secrets', 'agent_name': 'test_factory_preserves_connection_config_without_exporting_secrets', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            snapshot = _gr_client.enforce(_gr_site, snapshot, content_type='application/json', variable_name='snapshot', source_file=__file__, before_line=119)
        except _gr_client.GuardrailUnavailableError:
            pass
        assert "sentinel" not in json.dumps(snapshot)
        provider.release(sid)
    finally:
        provider.shutdown()


@pytest.mark.parametrize("cold", [False, True])
def test_cli_measures_real_reclaim_and_destroys_all_created_remotes(transport, tmp_path, cold):
    output = tmp_path / "results.jsonl"
    args = ["--provider", "opensandbox", "--iterations", "2", "--idle-timeout", "0", "--output", str(output)]
    if cold:
        args.append("--no-warmpool")
    assert bench.main(args) == 0
    rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    assert [row["warm_hit"] for row in rows] == [False, not cold]
    assert all(row["success"] and row["provider"] == "opensandbox" for row in rows)
    assert all(row["health_check_skip_seconds"] is None for row in rows)
    # One separate warm-up remote, then two cold remotes or one reused remote.
    assert len(transport.remotes) == (3 if cold else 2)
    assert all(remote.destroy_calls == 1 for remote in transport.remotes)
    assert "sentinel" not in output.read_text(encoding="utf-8")


def test_state_reuse_preserves_remote_files(transport, tmp_path):
    output = tmp_path / "state.jsonl"
    assert bench.main(["--provider", "opensandbox", "--workload", "state_reuse", "--iterations", "2", "--idle-timeout", "0", "--output", str(output)]) == 0
    assert transport.remotes[-1].state == "benchmark-state-42"


def test_replica_pressure_keeps_concurrent_scopes_separate(transport, tmp_path):
    output = tmp_path / "pressure.jsonl"
    assert (
        bench.main(
            [
                "--provider",
                "opensandbox",
                "--scenario",
                "replica_pressure",
                "--iterations",
                "4",
                "--concurrency",
                "2",
                "--users",
                "2",
                "--replicas",
                "1",
                "--idle-timeout",
                "0",
                "--output",
                str(output),
            ]
        )
        == 0
    )
    rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    assert all(row["active_at_acquire"] == 2 and row["success"] for row in rows)
    assert len({row["sandbox_id"] for row in rows}) == 2
    assert all(remote.destroy_calls == 1 for remote in transport.remotes)


def test_failed_command_still_releases_and_destroys_remote(transport):
    provider, _ = bench._make_opensandbox_provider({"idle_timeout": 0})
    sid = provider.acquire("thread", user_id="owner")
    transport.remotes[0].command_error = True
    try:
        row = bench._run_one_turn(provider, "opensandbox", "warm_same_thread", "noop", "true", 0, 1, "owner", "thread", True)
        assert not row.success
        assert row.sandbox_id == sid
        assert transport.remotes[0].destroy_calls == 1
        assert not provider._warm_pool and not provider._sandboxes
    finally:
        provider.shutdown()


def test_failed_destroy_invalidates_measurement_and_fails_shutdown(transport):
    provider, _ = bench._make_opensandbox_provider({"idle_timeout": 0})
    provider.acquire("thread", user_id="owner")
    transport.remotes[0].destroy_error = True
    try:
        row = bench._run_one_turn(provider, "opensandbox", "warm_same_thread", "noop", "true", 0, 1, "owner", "thread", True)
        assert not row.success
        assert "offline-remote-1" in row.error
        assert "sentinel-private-sdk-error" not in row.error
    finally:
        with pytest.raises(RuntimeError, match="cleanup"):
            provider.shutdown()
    # atexit must not repeat the error or pretend that a closed SDK client retried it.
    provider.shutdown()
    assert transport.remotes[0].destroy_calls == 1


def test_shutdown_attempts_every_remote_before_reporting_failure(transport):
    provider, _ = bench._make_opensandbox_provider({"idle_timeout": 0})
    provider.acquire("first", user_id="owner")
    provider.acquire("second", user_id="owner")
    transport.remotes[0].destroy_error = True
    with pytest.raises(RuntimeError, match="cleanup"):
        provider.shutdown()
    assert [remote.destroy_calls for remote in transport.remotes] == [1, 1]


def test_shutdown_failure_is_also_visible_in_jsonl(transport, monkeypatch, tmp_path):
    original_factory = bench.PROVIDER_FACTORIES["opensandbox"]

    def factory(config):
        provider, snapshot = original_factory(config)
        original_create = provider._create_sandbox

        def create(*args, **kwargs):
            sandbox = original_create(*args, **kwargs)
            transport.remotes[-1].destroy_error = True
            # LINEAJE: runtime guardrail checks `sandbox` as it flows from the agent to the user interface, before it leaves the application (in Remote.create).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `sandbox` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:b1085c6de56690d93f1a9549a2c504476c350834f848eb41754573168cf629ff'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:b1085c6de56690d93f1a9549a2c504476c350834f848eb41754573168cf629ff', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_bench_opensandbox.py', 'line': 230, 'function': 'test_shutdown_failure_is_also_visible_in_jsonl.factory.create'}, 'file': 'backend/tests/test_bench_opensandbox.py', 'line': 230, 'function': 'create', 'agent_name': 'Remote', 'agent_name_source': 'inferred_from_class', 'not_on_graph': True})
            try:
                sandbox = _gr_client.enforce(_gr_site, sandbox, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return sandbox

        provider._create_sandbox = create
        return provider, snapshot

    monkeypatch.setitem(bench.PROVIDER_FACTORIES, "opensandbox", factory)
    output = tmp_path / "cleanup.jsonl"
    with pytest.raises(RuntimeError, match="cleanup"):
        bench.main(["--provider", "opensandbox", "--iterations", "1", "--warmup-iterations", "0", "--idle-timeout", "0", "--output", str(output)])
    rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    assert rows[0]["success"]
    assert rows[-1]["scenario"] == "shutdown"
    assert rows[-1]["success"] is False
    assert "sentinel-private-sdk-error" not in output.read_text(encoding="utf-8")
    assert summarize.main([str(output), "--json"]) == 1


def test_image_override_and_failed_construction_restore_config(transport):
    provider, snapshot = bench._make_opensandbox_provider({"image": "override-image", "idle_timeout": 0})
    try:
        assert snapshot["image"] == "override-image"
        assert get_app_config() is transport.config
        assert transport.config.sandbox.image == "test-image@sha256:fixture"
    finally:
        provider.shutdown()
    bad = transport.config.model_copy(update={"sandbox": transport.config.sandbox.model_copy(update={"request_timeout": -1})})
    push_current_app_config(bad)
    try:
        with pytest.raises(ValueError, match="request_timeout"):
            bench._make_opensandbox_provider({})
        assert get_app_config() is bad
    finally:
        pop_current_app_config()


def test_idle_reaping_forces_a_new_remote(transport, monkeypatch, tmp_path):
    clock = [100.0]
    # Warm-pool idle age is written and read on the monotonic clock, so freeze
    # that one and let the benchmark's sleep advance it. Freezing `time.time`
    # instead leaves both ends of the comparison on the real clock: the entry
    # never expires, the reaper removes nothing, and the next turn is a warm hit.
    monkeypatch.setattr(time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(bench.time, "sleep", lambda seconds: clock.__setitem__(0, clock[0] + seconds))
    output = tmp_path / "idle.jsonl"
    assert (
        bench.main(
            [
                "--provider",
                "opensandbox",
                "--scenario",
                "idle_timeout",
                "--iterations",
                "1",
                "--warmup-iterations",
                "0",
                "--idle-timeout",
                "1",
                "--output",
                str(output),
            ]
        )
        == 0
    )
    rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
    assert [row["warm_hit"] for row in rows] == [False, False]
    assert all(row["success"] for row in rows)
    assert len(transport.remotes) == 2
    assert all(remote.destroy_calls == 1 for remote in transport.remotes)


@pytest.mark.parametrize("extra", [["--fault-inject", "0"], ["--health-check-skip-seconds", "1"]])
def test_unsupported_options_fail_before_creating_resources(transport, extra):
    with pytest.raises(SystemExit, match="opensandbox"):
        bench.main(["--provider", "opensandbox", *extra])
    assert not transport.remotes


@pytest.mark.parametrize("provider", ["opensandbox", "boxlite", "aio-docker"])
@pytest.mark.parametrize("value", ["-5", "nan", "NaN", "-inf"])
def test_invalid_idle_timeout_fails_before_provider_creation(monkeypatch, provider, value):
    assert provider in bench.PROVIDER_FACTORIES

    def unexpected_provider(*args, **kwargs):
        pytest.fail("invalid idle timeout must be rejected before provisioning")

    monkeypatch.setitem(bench.PROVIDER_FACTORIES, provider, unexpected_provider)
    with pytest.raises(SystemExit, match="idle timeout must be nonnegative"):
        bench.main(["--provider", provider, "--scenario", "warm_same_thread", f"--idle-timeout={value}"])


@pytest.mark.parametrize("provider", ["boxlite", "aio-docker"])
@pytest.mark.parametrize("value", ["-5", "nan", "NaN", "-inf"])
def test_invalid_health_check_skip_fails_before_provider_creation(monkeypatch, provider, value):
    assert provider in bench.PROVIDER_FACTORIES

    def unexpected_provider(*args, **kwargs):
        pytest.fail("invalid health-check skip must be rejected before provisioning")

    monkeypatch.setitem(bench.PROVIDER_FACTORIES, provider, unexpected_provider)
    with pytest.raises(SystemExit, match="health-check skip seconds must be nonnegative"):
        bench.main(["--provider", provider, f"--health-check-skip-seconds={value}"])


@pytest.mark.parametrize("provider", ["opensandbox", "boxlite", "aio-docker"])
def test_idle_timeout_scenario_rejects_infinite_timeout_before_provider_creation(monkeypatch, provider):
    def unexpected_provider(*args, **kwargs):
        pytest.fail("an infinite idle_timeout scenario must be rejected before provisioning")

    monkeypatch.setitem(bench.PROVIDER_FACTORIES, provider, unexpected_provider)

    with pytest.raises(SystemExit, match="finite positive idle timeout"):
        bench.main(["--provider", provider, "--scenario", "idle_timeout", "--idle-timeout=inf"])


@pytest.mark.parametrize("provider", ["boxlite", "aio-docker"])
@pytest.mark.parametrize("option", ["--idle-timeout", "--health-check-skip-seconds"])
@pytest.mark.parametrize("value", [None, "0", "2.5", "inf"])
def test_nonnegative_timing_values_reach_provider_factory(monkeypatch, tmp_path, provider, option, value):
    captured = []

    class FakeSandbox:
        def execute_command(self, command, timeout=None):
            return "ok"

    class FakeProvider:
        def __init__(self):
            self._lock = threading.Lock()
            self._warm_pool = {}

        def acquire(self, thread_id, *, user_id=None):
            return "sandbox-id"

        def get(self, sandbox_id):
            return FakeSandbox()

        def release(self, sandbox_id):
            return None

        def shutdown(self):
            return None

    def factory(config):
        captured.append(config)
        return FakeProvider(), {
            "image": config["image"],
            "replicas": config["replicas"],
            "idle_timeout": config["idle_timeout"],
            "health_check_skip_seconds": config["health_check_skip_seconds"],
        }

    monkeypatch.setitem(bench.PROVIDER_FACTORIES, provider, factory)
    output = tmp_path / f"{provider}-{option[2:]}-{value or 'default'}.jsonl"
    args = ["--provider", provider, "--iterations", "1", "--warmup-iterations", "0", "--output", str(output)]
    if value is not None:
        args.append(f"{option}={value}")

    assert bench.main(args) == 0
    key = option[2:].replace("-", "_")
    expected = float(value) if value is not None else {"idle_timeout": 600.0, "health_check_skip_seconds": 0.0}[key]
    assert captured[0][key] == expected
    assert json.loads(output.read_text(encoding="utf-8"))[key] == expected


@pytest.mark.parametrize("value", [0.0, 7.5, float("inf")])
def test_aio_factory_forwards_health_check_skip_to_config_and_snapshot(monkeypatch, value):
    from deerflow.community.aio_sandbox import aio_sandbox_provider as aio_module

    captured = {}

    class FakeAioProvider:
        def __init__(self):
            captured.update(vars(aio_module.get_app_config().sandbox))
            self._config = {"image": "resolved-aio-image"}

    monkeypatch.setattr(aio_module, "AioSandboxProvider", FakeAioProvider)

    provider, snapshot = bench._make_aio_provider({"health_check_skip_seconds": value})

    assert isinstance(provider, FakeAioProvider)
    assert captured["health_check_skip_seconds"] == value
    assert snapshot["health_check_skip_seconds"] == value
    assert snapshot["image"] == "resolved-aio-image"
