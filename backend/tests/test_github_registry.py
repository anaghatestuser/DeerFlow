"""Tests for the GitHub binding registry."""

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


from pathlib import Path

import pytest
import yaml

from app.gateway.github.registry import (
    _invalidate_cache,
    build_github_agent_registry,
    lookup_agents,
)


def _write_agent(base: Path, user_id: str, name: str, body: dict) -> Path:
    agent_dir = base / "users" / user_id / "agents" / name
    agent_dir.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = yaml.safe_dump(body)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_agent).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:c6f7d89951ebcf5d645d58852a21d5109ca516d43764ed39b08e164053e2ce82'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c6f7d89951ebcf5d645d58852a21d5109ca516d43764ed39b08e164053e2ce82', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_github_registry.py', 'line': 20, 'function': '_write_agent'}, 'file': 'backend/tests/test_github_registry.py', 'line': 20, 'function': '_write_agent', 'agent_name': '_write_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=20)
    except _gr_client.GuardrailUnavailableError:
        pass
    (agent_dir / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `agent_dir` as it flows from the agent to the user interface, before it leaves the application (in _write_agent).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `agent_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:58203e9a0f862f8edca90725d792e9ccbb87197f10ef17b7d5421c2923c5f427'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:58203e9a0f862f8edca90725d792e9ccbb87197f10ef17b7d5421c2923c5f427', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_github_registry.py', 'line': 21, 'function': '_write_agent'}, 'file': 'backend/tests/test_github_registry.py', 'line': 21, 'function': '_write_agent', 'agent_name': '_write_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        agent_dir = _gr_client.enforce(_gr_site, agent_dir, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return agent_dir


def _write_legacy_agent(base: Path, name: str, body: dict) -> Path:
    """Write an agent under the pre-user-isolation shared layout at ``{base}/agents/{name}/``."""
    agent_dir = base / "agents" / name
    agent_dir.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = yaml.safe_dump(body)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_legacy_agent).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:f3743fd3f981259752ed38b05c4bd765f12a40ceca62d95dee35d690423a8fb0'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:f3743fd3f981259752ed38b05c4bd765f12a40ceca62d95dee35d690423a8fb0', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_github_registry.py', 'line': 28, 'function': '_write_legacy_agent'}, 'file': 'backend/tests/test_github_registry.py', 'line': 28, 'function': '_write_legacy_agent', 'agent_name': '_write_legacy_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=28)
    except _gr_client.GuardrailUnavailableError:
        pass
    (agent_dir / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    # LINEAJE: runtime guardrail checks `agent_dir` as it flows from the agent to the user interface, before it leaves the application (in _write_legacy_agent).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `agent_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a8a173ea6805dd69217294158fff3f60ea579207d2d3294dd428e723b23e2b21'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a8a173ea6805dd69217294158fff3f60ea579207d2d3294dd428e723b23e2b21', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_github_registry.py', 'line': 29, 'function': '_write_legacy_agent'}, 'file': 'backend/tests/test_github_registry.py', 'line': 29, 'function': '_write_legacy_agent', 'agent_name': '_write_legacy_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        agent_dir = _gr_client.enforce(_gr_site, agent_dir, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return agent_dir


@pytest.fixture()
def base_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Isolate the agents store for this test.

    Also drops the registry's module-level mtime cache: tmp_path is
    freshly minted per test and the previous test's cache signature
    would otherwise survive into this one and short-circuit the scan.
    """
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    from deerflow.config import paths as paths_module

    monkeypatch.setattr(paths_module, "_paths", None)
    _invalidate_cache()
    # LINEAJE: runtime guardrail checks `tmp_path` as it flows from the agent to the user interface, before it leaves the application (in base_dir).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `tmp_path` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9e5ef652121e560073893714e8699c90bc806e36ab8c64964944e346cd744bc8'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9e5ef652121e560073893714e8699c90bc806e36ab8c64964944e346cd744bc8', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/tests/test_github_registry.py', 'line': 45, 'function': 'base_dir'}, 'file': 'backend/tests/test_github_registry.py', 'line': 45, 'function': 'base_dir', 'agent_name': 'base_dir', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        tmp_path = _gr_client.enforce(_gr_site, tmp_path, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return tmp_path


def test_registry_empty_when_no_agents(base_dir: Path) -> None:
    registry = build_github_agent_registry()
    assert registry == {}


def test_registry_skips_agents_without_github_block(base_dir: Path) -> None:
    _write_agent(base_dir, "default", "plain", {"name": "plain"})
    registry = build_github_agent_registry()
    assert registry == {}


def test_registry_indexes_by_repo_and_event(base_dir: Path) -> None:
    _write_agent(
        base_dir,
        "default",
        "coding-llm-gateway",
        {
            "name": "coding-llm-gateway",
            "github": {
                "bindings": [
                    {
                        "repo": "zhfeng/llm-gateway",
                        "triggers": {"pull_request": {"actions": ["opened"]}},
                    }
                ],
            },
        },
    )
    registry = build_github_agent_registry()
    matched = lookup_agents(registry, "zhfeng/llm-gateway", "pull_request")
    assert len(matched) == 1
    assert matched[0].agent.name == "coding-llm-gateway"
    assert matched[0].user_id == "default"
    assert matched[0].agent.github.installation_id is None  # default


def test_registry_does_not_register_events_the_binding_omits(base_dir: Path) -> None:
    # Events are opt-in per binding. A binding with an empty trigger map
    # registers for nothing — the dispatcher will never fan a webhook out
    # to this agent. (Tightened from the old behavior, which auto-included
    # all default-enabled events.)
    _write_agent(
        base_dir,
        "default",
        "silent",
        {
            "name": "silent",
            "github": {"bindings": [{"repo": "a/b"}]},
        },
    )
    registry = build_github_agent_registry()
    for event in (
        "pull_request",
        "issue_comment",
        "pull_request_review_comment",
        "pull_request_review",
        "issues",
        "ping",
    ):
        assert lookup_agents(registry, "a/b", event) == [], event


def test_registry_indexes_only_explicitly_listed_events(base_dir: Path) -> None:
    # An explicit ``pull_request: {}`` opts the agent in for PR events ONLY —
    # not the other default-enabled events.
    _write_agent(
        base_dir,
        "default",
        "pr-only",
        {
            "name": "pr-only",
            "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]},
        },
    )
    registry = build_github_agent_registry()
    assert len(lookup_agents(registry, "a/b", "pull_request")) == 1
    assert lookup_agents(registry, "a/b", "issue_comment") == []
    assert lookup_agents(registry, "a/b", "pull_request_review_comment") == []


def test_registry_picks_up_event_only_via_explicit_trigger_override(base_dir: Path) -> None:
    # ``issues`` is disabled by default, but an explicit trigger entry opts in.
    _write_agent(
        base_dir,
        "default",
        "issue-bot",
        {
            "name": "issue-bot",
            "github": {"bindings": [{"repo": "a/b", "triggers": {"issues": {}}}]},
        },
    )
    registry = build_github_agent_registry()
    matched = lookup_agents(registry, "a/b", "issues")
    assert len(matched) == 1
    assert matched[0].agent.name == "issue-bot"


def test_registry_supports_multiple_agents_on_same_repo_event(base_dir: Path) -> None:
    for n in ("alpha", "beta"):
        _write_agent(
            base_dir,
            "default",
            n,
            {
                "name": n,
                "github": {
                    "bindings": [
                        {"repo": "a/b", "triggers": {"pull_request": {}}},
                    ],
                },
            },
        )
    registry = build_github_agent_registry()
    matched = lookup_agents(registry, "a/b", "pull_request")
    names = sorted(m.agent.name for m in matched)
    assert names == ["alpha", "beta"]


def test_registry_supports_one_agent_on_multiple_repos(base_dir: Path) -> None:
    _write_agent(
        base_dir,
        "default",
        "multi",
        {
            "name": "multi",
            "github": {
                "bindings": [
                    {"repo": "a/one", "triggers": {"pull_request": {}}},
                    {"repo": "a/two", "triggers": {"pull_request": {}}},
                ],
            },
        },
    )
    registry = build_github_agent_registry()
    assert len(lookup_agents(registry, "a/one", "pull_request")) == 1
    assert len(lookup_agents(registry, "a/two", "pull_request")) == 1
    assert lookup_agents(registry, "a/three", "pull_request") == []


def test_registry_scans_multiple_users(base_dir: Path) -> None:
    _write_agent(
        base_dir,
        "default",
        "agent-a",
        {"name": "agent-a", "github": {"bindings": [{"repo": "x/y", "triggers": {"pull_request": {}}}]}},
    )
    _write_agent(
        base_dir,
        "alice",
        "agent-b",
        {"name": "agent-b", "github": {"bindings": [{"repo": "x/y", "triggers": {"pull_request": {}}}]}},
    )
    registry = build_github_agent_registry()
    matched = lookup_agents(registry, "x/y", "pull_request")
    user_ids = sorted(m.user_id for m in matched)
    assert user_ids == ["alice", "default"]


def test_registry_skips_broken_agent_config(base_dir: Path, caplog: pytest.LogCaptureFixture) -> None:
    # One good, one with malformed YAML.
    _write_agent(
        base_dir,
        "default",
        "good",
        {"name": "good", "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]}},
    )
    bad_dir = base_dir / "users" / "default" / "agents" / "broken"
    bad_dir.mkdir(parents=True)
    _lineaje_payload = "this: : not : valid\n"
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_registry_skips_broken_agent_config).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:9a8d7fb160f486a88c44785e32da6f891e6c814f85c821fcdbefde81f66056a5'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:9a8d7fb160f486a88c44785e32da6f891e6c814f85c821fcdbefde81f66056a5', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_github_registry.py', 'line': 216, 'function': 'test_registry_skips_broken_agent_config'}, 'file': 'backend/tests/test_github_registry.py', 'line': 216, 'function': 'test_registry_skips_broken_agent_config', 'agent_name': 'test_registry_skips_broken_agent_config', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=216)
    except _gr_client.GuardrailUnavailableError:
        pass
    (bad_dir / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")
    with caplog.at_level("WARNING", logger="app.gateway.github.registry"):
        registry = build_github_agent_registry()
    assert any("broken" in rec.message for rec in caplog.records)
    matched = lookup_agents(registry, "a/b", "pull_request")
    assert [m.agent.name for m in matched] == ["good"]


# ---------------------------------------------------------------------------
# mtime-keyed cache
# ---------------------------------------------------------------------------


def test_registry_cache_returns_same_object_on_warm_call(base_dir: Path) -> None:
    """Identical (user_id, agent, mtime) signature → no YAML reparse.

    The warm path only does iterdir + stat per agent — the dominant
    YAML-parse cost is skipped. We verify by reference identity: the
    cache returns the same dict object across calls so any caller that
    holds a reference sees a coherent snapshot.
    """
    _write_agent(
        base_dir,
        "default",
        "alpha",
        {"name": "alpha", "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]}},
    )
    first = build_github_agent_registry()
    second = build_github_agent_registry()
    assert first is second  # same object, no rebuild
    assert lookup_agents(first, "a/b", "pull_request")[0].agent.name == "alpha"


def test_registry_cache_invalidates_on_new_agent(base_dir: Path) -> None:
    """Adding a new agent on disk invalidates the cache.

    Operator edits between webhook deliveries must be visible without a
    process restart — the mtime signature changes when a new entry is
    added, so the next call rebuilds.
    """
    _write_agent(
        base_dir,
        "default",
        "alpha",
        {"name": "alpha", "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]}},
    )
    first = build_github_agent_registry()
    assert {m.agent.name for m in lookup_agents(first, "a/b", "pull_request")} == {"alpha"}

    _write_agent(
        base_dir,
        "default",
        "beta",
        {"name": "beta", "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]}},
    )
    second = build_github_agent_registry()
    assert second is not first
    assert {m.agent.name for m in lookup_agents(second, "a/b", "pull_request")} == {"alpha", "beta"}


def test_registry_cache_invalidates_on_config_edit(base_dir: Path) -> None:
    """Editing config.yaml advances mtime and triggers a rebuild.

    Pure mtime-bump suffices: an operator who edits the file with the
    same byte content (touch) still gets a fresh parse — which is
    desirable; no harm done.
    """
    agent_dir = _write_agent(
        base_dir,
        "default",
        "edited",
        {"name": "edited", "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]}},
    )
    first = build_github_agent_registry()
    assert {m.agent.name for m in lookup_agents(first, "a/b", "pull_request")} == {"edited"}

    # Rewrite with a different repo binding and bump the mtime well past
    # filesystem granularity so the change is observable.
    import os
    import time

    _lineaje_payload = yaml.safe_dump({"name": "edited", "github": {"bindings": [{"repo": "c/d", "triggers": {"pull_request": {}}}]}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_registry_cache_invalidates_on_config_edit).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:79d124888eb25d0f75638bbc4b53661337c8d5ad580e947994d980bc593d2001'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:79d124888eb25d0f75638bbc4b53661337c8d5ad580e947994d980bc593d2001', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_github_registry.py', 'line': 297, 'function': 'test_registry_cache_invalidates_on_config_edit'}, 'file': 'backend/tests/test_github_registry.py', 'line': 297, 'function': 'test_registry_cache_invalidates_on_config_edit', 'agent_name': 'test_registry_cache_invalidates_on_config_edit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=297)
    except _gr_client.GuardrailUnavailableError:
        pass
    (agent_dir / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    future = time.time() + 5
    os.utime(agent_dir / "config.yaml", (future, future))

    second = build_github_agent_registry()
    assert second is not first
    assert lookup_agents(second, "a/b", "pull_request") == []
    assert {m.agent.name for m in lookup_agents(second, "c/d", "pull_request")} == {"edited"}


# ---------------------------------------------------------------------------
# Legacy shared layout ({base_dir}/agents/) for unmigrated installations
# ---------------------------------------------------------------------------


def test_registry_indexes_legacy_shared_agent(base_dir: Path) -> None:
    """Legacy ``{base_dir}/agents/{name}/`` still indexes for unmigrated installs.

    CLAUDE.md commits to the legacy layout as a read-only fallback, and
    ``load_agent_config(name)`` resolves it under DEFAULT_USER_ID. The
    GitHub registry must agree, or an unmigrated install with a
    ``github:`` block silently fans out to nothing.
    """
    _write_legacy_agent(
        base_dir,
        "shared-bot",
        {"name": "shared-bot", "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]}},
    )
    registry = build_github_agent_registry()
    matched = lookup_agents(registry, "a/b", "pull_request")
    assert len(matched) == 1
    assert matched[0].agent.name == "shared-bot"
    # Legacy agents are bucketed under DEFAULT_USER_ID — same as load_agent_config().
    assert matched[0].user_id == "default"


def test_registry_per_user_entry_shadows_legacy_with_same_name(base_dir: Path) -> None:
    """A ``users/default/agents/{name}/`` entry hides the legacy ``agents/{name}/`` entry.

    Mirrors ``list_custom_agents``' precedence so migration is a no-op for
    the registry — the legacy row stops appearing the moment the per-user
    copy lands, and no duplicate trigger sets bleed through.
    """
    # Different trigger set on each so we can tell which one won.
    _write_legacy_agent(
        base_dir,
        "shadowed",
        {"name": "shadowed", "github": {"bindings": [{"repo": "legacy/repo", "triggers": {"pull_request": {}}}]}},
    )
    _write_agent(
        base_dir,
        "default",
        "shadowed",
        {"name": "shadowed", "github": {"bindings": [{"repo": "user/repo", "triggers": {"pull_request": {}}}]}},
    )
    registry = build_github_agent_registry()
    # Per-user binding wins.
    assert len(lookup_agents(registry, "user/repo", "pull_request")) == 1
    # Legacy binding does not appear.
    assert lookup_agents(registry, "legacy/repo", "pull_request") == []


def test_registry_legacy_cache_invalidates_on_legacy_config_edit(base_dir: Path) -> None:
    """Editing a legacy ``{base_dir}/agents/{name}/config.yaml`` invalidates the cache."""
    agent_dir = _write_legacy_agent(
        base_dir,
        "legacy-edited",
        {"name": "legacy-edited", "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]}},
    )
    first = build_github_agent_registry()
    assert {m.agent.name for m in lookup_agents(first, "a/b", "pull_request")} == {"legacy-edited"}

    import os
    import time

    _lineaje_payload = yaml.safe_dump({"name": "legacy-edited", "github": {"bindings": [{"repo": "c/d", "triggers": {"pull_request": {}}}]}})
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_registry_legacy_cache_invalidates_on_legacy_config_edit).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:aca7b52923ec3ee5ea9fa3f7eaa8bb495bb6bda9c2c4de26b6e81f7c9de45056'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:aca7b52923ec3ee5ea9fa3f7eaa8bb495bb6bda9c2c4de26b6e81f7c9de45056', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_github_registry.py', 'line': 375, 'function': 'test_registry_legacy_cache_invalidates_on_legacy_config_edit'}, 'file': 'backend/tests/test_github_registry.py', 'line': 375, 'function': 'test_registry_legacy_cache_invalidates_on_legacy_config_edit', 'agent_name': 'test_registry_legacy_cache_invalidates_on_legacy_config_edit', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=375)
    except _gr_client.GuardrailUnavailableError:
        pass
    (agent_dir / "config.yaml").write_text(
        _lineaje_payload,
        encoding="utf-8",
    )
    future = time.time() + 5
    os.utime(agent_dir / "config.yaml", (future, future))

    second = build_github_agent_registry()
    assert second is not first
    assert lookup_agents(second, "a/b", "pull_request") == []
    assert {m.agent.name for m in lookup_agents(second, "c/d", "pull_request")} == {"legacy-edited"}


def test_registry_cache_invalidates_on_agent_deletion(base_dir: Path) -> None:
    """Removing an agent dir drops it from the next registry."""
    _write_agent(
        base_dir,
        "default",
        "alpha",
        {"name": "alpha", "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]}},
    )
    agent_dir = _write_agent(
        base_dir,
        "default",
        "doomed",
        {"name": "doomed", "github": {"bindings": [{"repo": "a/b", "triggers": {"pull_request": {}}}]}},
    )
    first = build_github_agent_registry()
    assert {m.agent.name for m in lookup_agents(first, "a/b", "pull_request")} == {"alpha", "doomed"}

    import shutil

    # LINEAJE: runtime guardrail checks `agent_dir` as it flows from the agent to system, at a security decision (in test_registry_cache_invalidates_on_agent_deletion).
    #   Detected: this statement moves data from the agent to system with no runtime policy check (detection confidence: medium).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_029; sensitive values in `agent_dir` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8a7264b4363a76a0f1766b2dbea32b73fee568f18594411bee0703f4bddbd9c1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a7264b4363a76a0f1766b2dbea32b73fee568f18594411bee0703f4bddbd9c1', phase='security_decision', boundary={'source': 'agent_message', 'sink': 'agent_message'}, fail_mode='BLOCK', source_type='agent', destination_type='system', components={'invocation': {'file': 'backend/tests/test_github_registry.py', 'line': 407, 'function': 'test_registry_cache_invalidates_on_agent_deletion'}, 'file': 'backend/tests/test_github_registry.py', 'line': 407, 'function': 'test_registry_cache_invalidates_on_agent_deletion', 'agent_name': 'test_registry_cache_invalidates_on_agent_deletion', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        agent_dir = _gr_client.enforce(_gr_site, agent_dir, content_type='application/json', variable_name='agent_dir', source_file=__file__, before_line=407)
    except _gr_client.GuardrailUnavailableError:
        pass
    shutil.rmtree(agent_dir)
    second = build_github_agent_registry()
    assert second is not first
    assert {m.agent.name for m in lookup_agents(second, "a/b", "pull_request")} == {"alpha"}
