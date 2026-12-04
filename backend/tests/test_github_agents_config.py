"""Tests for the GitHub binding block on :class:`AgentConfig`.

Verifies the new ``github:`` block parses correctly when present, is ``None``
when absent (so every existing agent continues to load unchanged), and that
``load_agent_config`` round-trips through YAML correctly.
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


from pathlib import Path

import pytest
import yaml

from deerflow.config.agents_config import (
    AgentConfig,
    GitHubAgentConfig,
    GitHubBinding,
    GitHubTriggerConfig,
    load_agent_config,
)


def test_github_field_defaults_to_none() -> None:
    cfg = AgentConfig(name="solo")
    assert cfg.github is None


def test_github_block_parses_full_shape() -> None:
    cfg = AgentConfig(
        name="coding-llm-gateway",
        github={
            "installation_id": 123456,
            "bindings": [
                {
                    "repo": "zhfeng/llm-gateway",
                    "triggers": {
                        "pull_request": {"actions": ["opened", "reopened"]},
                        "issue_comment": {
                            "require_mention": True,
                            "allow_authors": ["zhfeng"],
                            "mention_login": "coding-llm-gateway-bot",
                        },
                    },
                }
            ],
        },
    )
    assert isinstance(cfg.github, GitHubAgentConfig)
    assert cfg.github.installation_id == 123456
    assert len(cfg.github.bindings) == 1
    binding = cfg.github.bindings[0]
    assert isinstance(binding, GitHubBinding)
    assert binding.repo == "zhfeng/llm-gateway"
    assert set(binding.triggers.keys()) == {"pull_request", "issue_comment"}
    pr = binding.triggers["pull_request"]
    assert isinstance(pr, GitHubTriggerConfig)
    assert pr.actions == ["opened", "reopened"]
    assert pr.require_mention is False
    assert pr.allow_authors == []
    assert pr.allow_authors_bypass_mention is True
    assert pr.allow_author_associations == ["OWNER", "MEMBER", "COLLABORATOR"]
    comment = binding.triggers["issue_comment"]
    assert comment.require_mention is True
    assert comment.allow_authors == ["zhfeng"]
    assert comment.allow_authors_bypass_mention is True
    assert comment.allow_author_associations == ["OWNER", "MEMBER", "COLLABORATOR"]
    assert comment.mention_login == "coding-llm-gateway-bot"


def test_github_block_minimal_uses_defaults() -> None:
    cfg = AgentConfig(name="x", github={})
    assert cfg.github is not None
    assert cfg.github.installation_id is None
    assert cfg.github.bindings == []
    # recursion_limit defaults to None — the channel default (250) is
    # applied later by ChannelManager._resolve_run_params, not here.
    assert cfg.github.recursion_limit is None


def test_github_recursion_limit_parses() -> None:
    cfg = AgentConfig(name="refactorer", github={"recursion_limit": 500})
    assert cfg.github is not None
    assert cfg.github.recursion_limit == 500


def test_github_trigger_invalid_type_raises() -> None:
    with pytest.raises(Exception):  # noqa: PT011 — pydantic ValidationError subclasses Exception
        AgentConfig(
            name="x",
            github={"bindings": [{"repo": "a/b", "triggers": {"pull_request": "not-an-object"}}]},
        )


def test_github_bindings_must_have_repo() -> None:
    with pytest.raises(Exception):  # noqa: PT011
        AgentConfig(name="x", github={"bindings": [{"triggers": {}}]})


def test_github_trigger_allow_author_associations_normalizes_and_deduplicates() -> None:
    trigger = GitHubTriggerConfig(allow_author_associations=[" owner ", "collaborator", "OWNER"])
    assert trigger.allow_author_associations == ["OWNER", "COLLABORATOR"]


def test_github_trigger_allow_author_associations_empty_list_preserved() -> None:
    trigger = GitHubTriggerConfig(allow_author_associations=[])
    assert trigger.allow_author_associations == []


def test_github_trigger_allow_author_associations_rejects_unknown_value() -> None:
    with pytest.raises(ValueError, match="Unknown GitHub author_association"):
        GitHubTriggerConfig(allow_author_associations=["OWNER", "ADMIN"])


def test_github_trigger_allow_authors_strips_blank_entries() -> None:
    trigger = GitHubTriggerConfig(allow_authors=[" alice ", "", "   ", "bob"])
    assert trigger.allow_authors == ["alice", "bob"]


def test_github_trigger_allow_authors_null_coerces_to_empty_list() -> None:
    cfg = AgentConfig.model_validate(
        {
            "name": "x",
            "github": {"bindings": [{"repo": "a/b", "triggers": {"issue_comment": {"allow_authors": None}}}]},
        }
    )
    assert cfg.github is not None
    assert cfg.github.bindings[0].triggers["issue_comment"].allow_authors == []


def test_github_trigger_allow_authors_non_list_rejected() -> None:
    with pytest.raises(Exception):  # noqa: PT011
        GitHubTriggerConfig(allow_authors="alice")  # type: ignore[arg-type]


def test_github_trigger_allow_author_associations_null_rejected() -> None:
    with pytest.raises(Exception):  # noqa: PT011
        GitHubTriggerConfig(allow_author_associations=None)  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# YAML round-trip via load_agent_config
# ---------------------------------------------------------------------------


def _write_agent(base: Path, user_id: str, name: str, body: dict) -> None:
    agent_dir = base / "users" / user_id / "agents" / name
    agent_dir.mkdir(parents=True, exist_ok=True)
    _lineaje_payload = yaml.safe_dump(body)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in _write_agent).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dee8839d2ceadaa59d875f9da07eb1101a9275316bd032bcf063b31726af18cf'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dee8839d2ceadaa59d875f9da07eb1101a9275316bd032bcf063b31726af18cf', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_github_agents_config.py', 'line': 149, 'function': '_write_agent'}, 'file': 'backend/tests/test_github_agents_config.py', 'line': 149, 'function': '_write_agent', 'agent_name': '_write_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=149)
    except _gr_client.GuardrailUnavailableError:
        pass
    (agent_dir / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")


def test_load_agent_config_reads_github_block(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    # Reset the singleton so the new HOME is picked up.
    from deerflow.config import paths as paths_module

    monkeypatch.setattr(paths_module, "_paths", None)

    body = {
        "name": "coding-llm-gateway",
        "model": "claude-sonnet-4-6",
        "github": {
            "installation_id": 999,
            "bindings": [
                {
                    "repo": "zhfeng/llm-gateway",
                    "triggers": {
                        "pull_request": {"actions": ["opened"]},
                    },
                }
            ],
        },
    }
    _write_agent(tmp_path, "default", "coding-llm-gateway", body)

    cfg = load_agent_config("coding-llm-gateway", user_id="default")
    assert cfg is not None
    assert cfg.github is not None
    assert cfg.github.installation_id == 999
    assert cfg.github.bindings[0].repo == "zhfeng/llm-gateway"
    assert cfg.github.bindings[0].triggers["pull_request"].actions == ["opened"]


def test_load_agent_config_without_github_block_is_none(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    from deerflow.config import paths as paths_module

    monkeypatch.setattr(paths_module, "_paths", None)

    _write_agent(tmp_path, "default", "plain-agent", {"name": "plain-agent"})
    cfg = load_agent_config("plain-agent", user_id="default")
    assert cfg is not None
    assert cfg.github is None


# ---------------------------------------------------------------------------
# Single-binding-per-repo validator (PR feedback R3)
# ---------------------------------------------------------------------------


def test_duplicate_bindings_same_repo_rejected() -> None:
    """Two bindings on the same repo must fail validation.

    Pre-R3 the dispatcher silently picked the FIRST binding for the repo,
    so a second binding with a different ``triggers:`` map would never fire
    its events. Fail loudly at config load instead.
    """
    with pytest.raises(ValueError, match="duplicate repos"):
        GitHubAgentConfig(
            bindings=[
                GitHubBinding(repo="a/b", triggers={"pull_request": GitHubTriggerConfig()}),
                GitHubBinding(repo="a/b", triggers={"issue_comment": GitHubTriggerConfig()}),
            ],
        )


def test_duplicate_bindings_error_lists_offending_repo() -> None:
    """The error mentions every duplicate repo so operators can locate them."""
    with pytest.raises(ValueError) as excinfo:
        GitHubAgentConfig(
            bindings=[
                GitHubBinding(repo="x/one"),
                GitHubBinding(repo="x/two"),
                GitHubBinding(repo="x/one"),
                GitHubBinding(repo="x/two"),
            ],
        )
    msg = str(excinfo.value)
    assert "x/one" in msg
    assert "x/two" in msg


def test_distinct_repo_bindings_allowed() -> None:
    """One agent with bindings on different repos is fine (the common case)."""
    cfg = GitHubAgentConfig(
        bindings=[
            GitHubBinding(repo="a/one"),
            GitHubBinding(repo="a/two"),
            GitHubBinding(repo="b/three"),
        ],
    )
    assert [b.repo for b in cfg.bindings] == ["a/one", "a/two", "b/three"]


def test_load_agent_config_rejects_duplicate_repo_bindings(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """End-to-end: load_agent_config surfaces the validator error from YAML."""
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    from deerflow.config import paths as paths_module

    monkeypatch.setattr(paths_module, "_paths", None)

    agent_dir = tmp_path / "users" / "default" / "agents" / "broken"
    agent_dir.mkdir(parents=True)
    body = {
        "name": "broken",
        "github": {
            "bindings": [
                {"repo": "a/b", "triggers": {"pull_request": {}}},
                {"repo": "a/b", "triggers": {"issue_comment": {}}},
            ],
        },
    }
    _lineaje_payload = yaml.safe_dump(body)
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_load_agent_config_rejects_duplicate_repo_bindings).
    #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:2d5154a755d23a608d2b7690c56249783c203c1b47b1e014addb5c32dd44120f'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:2d5154a755d23a608d2b7690c56249783c203c1b47b1e014addb5c32dd44120f', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_github_agents_config.py', 'line': 263, 'function': 'test_load_agent_config_rejects_duplicate_repo_bindings'}, 'file': 'backend/tests/test_github_agents_config.py', 'line': 263, 'function': 'test_load_agent_config_rejects_duplicate_repo_bindings', 'agent_name': 'test_load_agent_config_rejects_duplicate_repo_bindings', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=263)
    except _gr_client.GuardrailUnavailableError:
        pass
    (agent_dir / "config.yaml").write_text(_lineaje_payload, encoding="utf-8")

    with pytest.raises(ValueError, match="duplicate repos"):
        load_agent_config("broken", user_id="default")
