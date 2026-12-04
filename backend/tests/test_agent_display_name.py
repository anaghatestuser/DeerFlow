"""Display labels survive bootstrap and accept only safe Unicode text."""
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


from types import SimpleNamespace

import pytest
import yaml
from pydantic import ValidationError
from sqlalchemy import create_engine

from app.gateway.routers.agents import AgentCreateRequest, AgentUpdateRequest
from deerflow.config.agents_config import AgentConfig
from deerflow.persistence.agents.base import parse_agent_config
from deerflow.persistence.agents.file import FileAgentStore
from deerflow.persistence.agents.model import AgentRow
from deerflow.persistence.agents.sql import SqlAgentStore
from deerflow.persistence.base import Base
from deerflow.tools.builtins.setup_agent_tool import setup_agent


@pytest.mark.parametrize("backend", ["file", "sql"])
@pytest.mark.parametrize("display_name", ["代码审查助手", None])
def test_bootstrap_preserves_owner_display_name(tmp_path, monkeypatch, backend, display_name):
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    if backend == "file":
        store = FileAgentStore()
    else:
        url = f"sqlite:///{tmp_path}/agents.db"
        engine = create_engine(url)
        Base.metadata.create_all(engine, tables=[AgentRow.__table__])
        engine.dispose()
        store = SqlAgentStore(url)
    monkeypatch.setattr("deerflow.tools.builtins.setup_agent_tool.get_agent_store", lambda: store)
    owner = "test-user-autouse"
    store.create("reviewer", {"display_name": display_name}, "old soul", user_id=owner)
    store.create("reviewer", {"display_name": "Other owner"}, "other soul", user_id="other")
    result = setup_agent.func(
        soul="new soul",
        description="rebootstrapped",
        skills=["test-skill"],
        runtime=SimpleNamespace(context={"agent_name": "reviewer"}, tool_call_id="test"),
    )
    assert result.update["created_agent_name"] == "reviewer"
    config = store.get("reviewer", user_id=owner)
    assert config.display_name == display_name
    assert config.description == "rebootstrapped"
    assert config.skills == ["test-skill"]
    assert store.get_soul("reviewer", user_id=owner) == "new soul"
    assert store.get("reviewer", user_id="other").display_name == "Other owner"


@pytest.mark.parametrize("model", [AgentConfig, AgentCreateRequest, AgentUpdateRequest])
@pytest.mark.parametrize("codepoint", [*range(0x20), *range(0x7F, 0xA0), 0xAD, 0x61C, 0x200B, 0x200E, 0x200F, *range(0x2028, 0x202F), *range(0x2060, 0x206A), 0xFEFF])
def test_display_name_rejects_controls(model, codepoint):
    for value in [f"a{chr(codepoint)}b", f"{chr(codepoint)}name", f"name{chr(codepoint)}"]:
        with pytest.raises(ValidationError):
            model(name="reviewer", display_name=value)


@pytest.mark.parametrize("model", [AgentConfig, AgentCreateRequest, AgentUpdateRequest])
@pytest.mark.parametrize("value", ["🦌" * 100, "代码审查助手", "مراجع الكود", "می\u200cروم", "👩‍💻", "e\u0301"])
def test_display_name_accepts_multilingual_text(model, value):
    assert model(name="reviewer", display_name=f"  {value}  ").display_name == value
    with pytest.raises(ValidationError):
        model(name="reviewer", display_name="🦌" * 101)


@pytest.mark.parametrize("value", ["\u200b" * 3, "\u200c\u200d", "\ufe0f", "\u0301"])
def test_invisible_only_labels_are_rejected(value):
    with pytest.raises(ValidationError):
        AgentCreateRequest(name="reviewer", display_name=value)


@pytest.mark.parametrize("backend", ["file", "sql"])
@pytest.mark.parametrize("value", ["x" * 150, 123, "\u200b", "a\u200fb", ["invalid"]])
def test_invalid_stored_label_does_not_hide_or_break_agent(tmp_path, monkeypatch, backend, value):
    monkeypatch.setenv("DEER_FLOW_HOME", str(tmp_path))
    owner = "test-user-autouse"
    raw = {"display_name": value, "description": "healthy", "model": "gpt-x"}
    if backend == "file":
        store = FileAgentStore()
        config_file = tmp_path / "users" / owner / "agents" / "reviewer" / "config.yaml"
        config_file.parent.mkdir(parents=True)
        _lineaje_payload = yaml.safe_dump(raw)
        # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to a file, before it is written to disk (in test_invalid_stored_label_does_not_hide_or_break_agent).
        #   Detected: this statement moves data from the agent to a file with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_025; sensitive values in `_lineaje_payload` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:bd7aa35c4a05c5bc1c36d89b47c6a3ff814c21dcff987687581409b8f2b2a236'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:bd7aa35c4a05c5bc1c36d89b47c6a3ff814c21dcff987687581409b8f2b2a236', phase='file_write', boundary={'source': 'agent_message', 'sink': 'file_content'}, fail_mode='BLOCK', source_type='agent', destination_type='file', components={'invocation': {'file': 'backend/tests/test_agent_display_name.py', 'line': 83, 'function': 'test_invalid_stored_label_does_not_hide_or_break_agent'}, 'file': 'backend/tests/test_agent_display_name.py', 'line': 83, 'function': 'test_invalid_stored_label_does_not_hide_or_break_agent', 'agent_name': 'test_invalid_stored_label_does_not_hide_or_break_agent', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=83)
        except _gr_client.GuardrailUnavailableError:
            pass
        config_file.write_text(_lineaje_payload, encoding="utf-8")
    else:
        url = f"sqlite:///{tmp_path}/agents.db"
        engine = create_engine(url)
        Base.metadata.create_all(engine, tables=[AgentRow.__table__])
        engine.dispose()
        store = SqlAgentStore(url)
        store.create("reviewer", raw, "old soul", user_id=owner)
    config = store.get("reviewer", user_id=owner)
    assert config.display_name is None
    assert config.description == "healthy"
    assert config.model == "gpt-x"
    assert store.list(user_id=owner)[0].name == "reviewer"
    assert store.list(user_id=owner)[0].display_name is None
    # Reads must not rewrite user-authored storage.
    if backend == "file":
        assert yaml.safe_load(config_file.read_text(encoding="utf-8")) == raw
    else:
        with store._Session() as session:
            assert session.query(AgentRow).one().config == raw
    monkeypatch.setattr("deerflow.tools.builtins.setup_agent_tool.get_agent_store", lambda: store)
    result = setup_agent.func(soul="new soul", description="rebootstrapped", runtime=SimpleNamespace(context={"agent_name": "reviewer"}, tool_call_id="test"))
    assert result.update["created_agent_name"] == "reviewer"
    assert store.get_soul("reviewer", user_id=owner) == "new soul"


def test_stored_label_tolerance_does_not_mask_other_errors():
    with pytest.raises(ValidationError):
        parse_agent_config({"display_name": 123, "description": []}, "reviewer")
