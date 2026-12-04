"""Tests for pre-runtime standalone Studio provenance repair."""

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
import json
import logging
import sys
from pathlib import Path
from uuid import NAMESPACE_DNS, uuid4, uuid5

from app.gateway.langgraph_studio import (
    configured_system_assistant_ids,
    repair_local_dev_persistence_before_runtime,
    repair_persisted_assistant_provenance,
)


def test_configured_system_assistant_ids_are_deterministic():
    namespace = uuid4()
    _lineaje_payload = ({
            "alpha": "./graph.py:alpha",
            "beta": "./graph.py:beta",
        })
    # LINEAJE: runtime guardrail checks `_lineaje_payload` as it flows from the agent to an external endpoint, before it leaves the application (in test_configured_system_assistant_ids_are_deterministic).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `_lineaje_payload` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:05a09fb59676ce787d33ff053b95e23e8707cd182d8f450ebed1db01b578ea6e'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:05a09fb59676ce787d33ff053b95e23e8707cd182d8f450ebed1db01b578ea6e', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/tests/test_langgraph_studio_lifespan.py', 'line': 21, 'function': 'test_configured_system_assistant_ids_are_deterministic'}, 'file': 'backend/tests/test_langgraph_studio_lifespan.py', 'line': 21, 'function': 'test_configured_system_assistant_ids_are_deterministic', 'agent_name': 'test_configured_system_assistant_ids_are_deterministic', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        _lineaje_payload = _gr_client.enforce(_gr_site, _lineaje_payload, content_type='application/json', variable_name='_lineaje_payload', source_file=__file__, before_line=21)
    except _gr_client.GuardrailUnavailableError:
        pass
    graphs = json.dumps(
        _lineaje_payload
    )

    assert configured_system_assistant_ids(graphs, namespace=namespace) == {
        str(uuid5(namespace, "alpha")),
        str(uuid5(namespace, "beta")),
    }


def test_configured_system_assistant_ids_skip_missing_or_empty_registry():
    assert configured_system_assistant_ids(None, namespace=NAMESPACE_DNS) == set()
    assert configured_system_assistant_ids("{}", namespace=NAMESPACE_DNS) == set()


def test_pre_runtime_repair_preserves_all_legacy_user_rows_and_versions():
    system_id = str(uuid4())
    forged_ids = [str(uuid4()) for _ in range(4)]
    ordinary_id = str(uuid4())
    store = {
        "assistants": [
            {
                "assistant_id": system_id,
                "metadata": {"created_by": "system"},
            },
            *[
                {
                    "assistant_id": assistant_id,
                    "metadata": {
                        "created_by": "system",
                        "user_id": "langgraph-studio-user",
                    },
                }
                for assistant_id in forged_ids
            ],
            {
                "assistant_id": ordinary_id,
                "metadata": {"created_by": "user", "user_id": "owner"},
            },
        ],
        "assistant_versions": [
            {
                "assistant_id": system_id,
                "version": 1,
                "metadata": {"created_by": "system"},
            },
            *[
                {
                    "assistant_id": assistant_id,
                    "version": version,
                    "metadata": {
                        "created_by": "system",
                        "user_id": "langgraph-studio-user",
                    },
                }
                for assistant_id in forged_ids
                for version in (1, 2)
            ],
            {
                "assistant_id": ordinary_id,
                "version": 1,
                "metadata": {"created_by": "user", "user_id": "owner"},
            },
        ],
    }

    result = repair_persisted_assistant_provenance(
        store,
        registered_system_ids={system_id},
    )

    assert result.removed_registered_assistants == 1
    assert result.removed_registered_versions == 1
    assert result.demoted_assistants == 4
    assert result.demoted_versions == 8
    assert [str(row["assistant_id"]) for row in store["assistants"]] == [*forged_ids, ordinary_id]
    assert len(store["assistant_versions"]) == 9
    assert all(row["metadata"]["created_by"] == "user" for row in store["assistants"])
    assert all(row["metadata"]["created_by"] == "user" for row in store["assistant_versions"])


def test_pre_runtime_repair_replaces_registered_id_even_with_forged_metadata():
    system_id = str(uuid4())
    store = {
        "assistants": [
            {
                "assistant_id": system_id,
                "metadata": {
                    "created_by": "user",
                    "user_id": "attacker",
                },
            }
        ],
        "assistant_versions": [
            {
                "assistant_id": system_id,
                "version": 1,
                "metadata": {
                    "created_by": "user",
                    "user_id": "attacker",
                },
            }
        ],
    }

    result = repair_persisted_assistant_provenance(
        store,
        registered_system_ids={system_id},
    )

    assert result.removed_registered_assistants == 1
    assert result.removed_registered_versions == 1
    assert store == {"assistants": [], "assistant_versions": []}


def test_pre_runtime_repair_skips_when_no_system_assistants_are_configured():
    marked_id = str(uuid4())
    store = {
        "assistants": [
            {
                "assistant_id": marked_id,
                "metadata": {"created_by": "system"},
            }
        ],
        "assistant_versions": [],
    }
    original = {
        "assistants": [dict(store["assistants"][0])],
        "assistant_versions": [],
    }

    result = repair_persisted_assistant_provenance(
        store,
        registered_system_ids=set(),
    )

    assert not result.changed
    assert store == original


def test_pre_runtime_repair_warns_when_registered_ids_match_no_persisted_rows(
    tmp_path: Path,
    caplog,
    monkeypatch,
):
    from langgraph.checkpoint.memory import PersistentDict

    persistence_path = tmp_path / ".langgraph_ops.pckl"
    store = PersistentDict(dict, filename=str(persistence_path))
    store["assistants"] = [
        {
            "assistant_id": str(uuid4()),
            "metadata": {
                "created_by": "system",
                "user_id": "langgraph-studio-user",
            },
        }
    ]
    store["assistant_versions"] = []
    store.sync()
    monkeypatch.setattr(
        "app.gateway.langgraph_studio.configured_system_assistant_ids",
        lambda _graphs_json: {"registered-assistant-id"},
    )

    with caplog.at_level(logging.WARNING, logger="app.gateway.langgraph_studio"):
        result = repair_local_dev_persistence_before_runtime(
            persistence_path=persistence_path,
            graphs_json=json.dumps({"registered_graph": "./graph.py:graph"}),
        )

    assert result.demoted_assistants == 1
    assert "matched no persisted registered assistant rows" in caplog.text


def test_langgraph_config_loads_the_pre_runtime_studio_app():
    config = json.loads((Path(__file__).resolve().parents[1] / "langgraph.json").read_text(encoding="utf-8"))

    assert config["http"]["app"].endswith("app/gateway/langgraph_studio.py:langgraph_app")


def test_studio_app_supports_langgraph_file_loader():
    """The CLI executes the custom app without first registering its module."""
    module_path = Path(__file__).resolve().parents[1] / "app" / "gateway" / "langgraph_studio.py"
    module_name = f"langgraph_studio_file_loader_{uuid4().hex}"
    spec = importlib.util.spec_from_file_location(module_name, module_path)

    assert spec is not None
    assert spec.loader is not None
    assert module_name not in sys.modules

    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module_name not in sys.modules
    assert module.langgraph_app is not None
