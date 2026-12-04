"""Tests for resolving semantic placements into real stack positions."""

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


from deerflow_extension_api import (
    AgentBuildContext,
    AgentScope,
    MiddlewarePlacement,
    Placement,
)
from langchain.agents import create_agent
from langchain.agents.middleware import AgentMiddleware
from langchain_core.language_models.fake_chat_models import FakeMessagesListChatModel
from langchain_core.messages import AIMessage

from deerflow.extensions.anchors import PlacementAnchor, inner_of, innermost, outer_of, outermost
from deerflow.extensions.injection import inject_middlewares
from deerflow.extensions.registry import ExtensionRegistry


class _Core:
    """Stand-in for a core middleware; only its type matters for anchoring."""


class _Retry(_Core):
    pass


class _Transform(_Core):
    pass


class _ToolError(_Core):
    pass


class _Last(_Core):
    pass


class _Probe(AgentMiddleware):
    def __init__(self, tag: str) -> None:
        super().__init__()
        self.tag = tag


class _NamedCoreMiddleware(AgentMiddleware):
    def __init__(self, name: str) -> None:
        super().__init__()
        self._name = name

    @property
    def name(self) -> str:
        return self._name


class _FakeModel(FakeMessagesListChatModel):
    def bind_tools(self, tools, **kwargs):  # type: ignore[override]
        return self


_ANCHORS = {
    Placement.MODEL_LOGICAL: outer_of(_Retry),
    Placement.MODEL_PHYSICAL: inner_of(_Transform),
    Placement.TOOL_VISIBLE: outermost(),
    Placement.TOOL_RAW: inner_of(_ToolError),
    Placement.STANDARD: outer_of(_Last),
}


def _stack() -> list[object]:
    return [_Retry(), _Transform(), _ToolError(), _Last()]


def _contributor(*placements: MiddlewarePlacement):
    class _C:
        def contribute_middlewares(self, app_store, ctx):
            return placements

    return _C()


def _extensions(*placements: MiddlewarePlacement):
    registry = ExtensionRegistry()
    with registry.attributed_to("demo:install"):
        registry.middlewares(_contributor(*placements))
    return registry.build()


def _ctx() -> AgentBuildContext:
    return AgentBuildContext(scope=AgentScope.LEAD)


def _tags(stack: list[object]) -> list[str]:
    from deerflow.extensions.isolation import IsolatedMiddleware

    out = []
    for m in stack:
        target = m.inner if isinstance(m, IsolatedMiddleware) else m
        out.append(target.tag if isinstance(target, _Probe) else type(target).__name__)
    # LINEAJE: runtime guardrail checks `out` as it flows from the agent to the user interface, before it leaves the application (in _tags).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `out` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:7ca018b81051d478e87a11792c8a606649ff39c05d03d17c25754a60a8b39e01'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:7ca018b81051d478e87a11792c8a606649ff39c05d03d17c25754a60a8b39e01', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'source': {'entity_type': 'agent', 'unique_org_id': 'vdna_k2mbB4j19hMjS2y5', 'repository_uri': 'https://github.com/anaghatestuser/deerflow', 'file_path': 'backend/tests/test_extension_injection.py', 'line': 177, 'name': 'agent'}, 'invocation': {'file': 'backend/tests/test_extension_injection.py', 'line': 101, 'function': '_tags'}, 'file': 'backend/tests/test_extension_injection.py', 'line': 101, 'function': '_tags', 'agent_name': '_tags', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        out = _gr_client.enforce(_gr_site, out, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return out


def test_outermost_lands_at_index_zero():
    probe = _Probe("visible")
    result, _, _ = inject_middlewares(
        _stack(),
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(MiddlewarePlacement(probe, Placement.TOOL_VISIBLE)),
    )
    assert _tags(result)[0] == "visible"


def test_outer_of_lands_immediately_before_the_anchor():
    probe = _Probe("decision")
    result, _, _ = inject_middlewares(
        _stack(),
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(MiddlewarePlacement(probe, Placement.MODEL_LOGICAL)),
    )
    assert _tags(result) == ["decision", "_Retry", "_Transform", "_ToolError", "_Last"]


def test_inner_of_lands_immediately_after_the_anchor():
    probe = _Probe("attempt")
    result, _, _ = inject_middlewares(
        _stack(),
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(MiddlewarePlacement(probe, Placement.MODEL_PHYSICAL)),
    )
    assert _tags(result) == ["_Retry", "_Transform", "attempt", "_ToolError", "_Last"]


def test_all_four_placements_nest_correctly():
    result, _, _ = inject_middlewares(
        _stack(),
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(
            MiddlewarePlacement(_Probe("visible"), Placement.TOOL_VISIBLE),
            MiddlewarePlacement(_Probe("decision"), Placement.MODEL_LOGICAL),
            MiddlewarePlacement(_Probe("attempt"), Placement.MODEL_PHYSICAL),
            MiddlewarePlacement(_Probe("raw"), Placement.TOOL_RAW),
        ),
    )
    assert _tags(result) == [
        "visible",
        "decision",
        "_Retry",
        "_Transform",
        "attempt",
        "_ToolError",
        "raw",
        "_Last",
    ]


def test_multiple_extension_middlewares_can_compile_into_one_agent():
    result, _, _ = inject_middlewares(
        [],
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(
            MiddlewarePlacement(_Probe("first"), Placement.TOOL_VISIBLE),
            MiddlewarePlacement(_Probe("second"), Placement.TOOL_VISIBLE),
        ),
    )

    agent = create_agent(
        _FakeModel(responses=[AIMessage(content="ok")]),
        middleware=result,
    )

    assert agent is not None


def test_extension_middleware_names_avoid_langgraph_reserved_characters():
    result, _, _ = inject_middlewares(
        [],
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(MiddlewarePlacement(_Probe("probe"), Placement.TOOL_VISIBLE)),
    )

    names = [middleware.name for middleware in result]
    assert all(":" not in name and "|" not in name for name in names)


def test_extension_middleware_names_are_stable_across_equivalent_builds():
    def build_names() -> list[str]:
        result, _, _ = inject_middlewares(
            [],
            _ANCHORS,
            AgentScope.LEAD,
            _ctx(),
            _extensions(
                MiddlewarePlacement(_Probe("first"), Placement.TOOL_VISIBLE),
                MiddlewarePlacement(_Probe("second"), Placement.TOOL_VISIBLE),
            ),
        )
        return [middleware.name for middleware in result]

    assert build_names() == build_names()


def test_extension_middleware_name_does_not_collide_with_the_core_stack():
    placement = MiddlewarePlacement(_Probe("probe"), Placement.TOOL_VISIBLE)
    first_result, _, _ = inject_middlewares(
        [],
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(placement),
    )
    core = _NamedCoreMiddleware(first_result[0].name)

    result, _, _ = inject_middlewares(
        [core],
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(placement),
    )

    agent = create_agent(
        _FakeModel(responses=[AIMessage(content="ok")]),
        middleware=result,
    )
    assert agent is not None


def test_scope_filters_out_non_matching_contributions():
    result, _, _ = inject_middlewares(
        _stack(),
        _ANCHORS,
        AgentScope.SUBAGENT,
        _ctx(),
        _extensions(MiddlewarePlacement(_Probe("lead-only"), Placement.STANDARD, scope=AgentScope.LEAD)),
    )
    assert "lead-only" not in _tags(result)


def test_scope_both_applies_everywhere():
    for scope in (AgentScope.LEAD, AgentScope.SUBAGENT):
        result, _, _ = inject_middlewares(
            _stack(),
            _ANCHORS,
            scope,
            _ctx(),
            _extensions(MiddlewarePlacement(_Probe("everywhere"), Placement.STANDARD)),
        )
        assert "everywhere" in _tags(result)


def test_order_field_breaks_ties_within_a_placement():
    result, _, _ = inject_middlewares(
        _stack(),
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(
            MiddlewarePlacement(_Probe("second"), Placement.TOOL_VISIBLE, order=10),
            MiddlewarePlacement(_Probe("first"), Placement.TOOL_VISIBLE, order=1),
        ),
    )
    assert _tags(result)[:2] == ["first", "second"]


def test_provenance_maps_index_to_source():
    probe = _Probe("visible")
    result, provenance, _ = inject_middlewares(
        _stack(),
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(MiddlewarePlacement(probe, Placement.TOOL_VISIBLE)),
    )
    assert provenance[0] == "demo:install"
    assert 1 not in provenance, "core middlewares carry no extension provenance"


def test_missing_anchor_falls_back_and_warns():
    """A conditionally-built stack may lack the anchor. Degrading silently
    would change what the extension observes with no signal."""
    anchors = {Placement.MODEL_PHYSICAL: PlacementAnchor.of(inner_of(_Transform), innermost())}
    stack = [_Retry(), _ToolError()]  # no _Transform
    result, _, diagnostics = inject_middlewares(
        stack,
        anchors,
        AgentScope.LEAD,
        _ctx(),
        _extensions(MiddlewarePlacement(_Probe("attempt"), Placement.MODEL_PHYSICAL)),
    )
    assert _tags(result)[-1] == "attempt"
    assert [d.level for d in diagnostics] == ["warning"]
    assert "MODEL_PHYSICAL" in diagnostics[0].message


def test_no_contributors_returns_the_stack_untouched():
    stack = _stack()
    result, provenance, diagnostics = inject_middlewares(stack, _ANCHORS, AgentScope.LEAD, _ctx(), ExtensionRegistry().build())
    assert result == stack
    assert provenance == {}
    assert diagnostics == []


def test_contributor_failure_is_isolated_to_that_extension():
    class _Boom:
        def contribute_middlewares(self, app_store, ctx):
            raise ValueError("contributor exploded")

    registry = ExtensionRegistry()
    with registry.attributed_to("bad:install"):
        registry.middlewares(_Boom())
    with registry.attributed_to("good:install"):
        registry.middlewares(_contributor(MiddlewarePlacement(_Probe("ok"), Placement.TOOL_VISIBLE)))

    result, _, diagnostics = inject_middlewares(_stack(), _ANCHORS, AgentScope.LEAD, _ctx(), registry.build())
    assert "ok" in _tags(result)
    assert any(d.level == "error" and d.source == "bad:install" for d in diagnostics)


def test_contributor_iterable_failure_is_isolated_to_that_extension():
    class _ExplodingIterable:
        def __iter__(self):
            raise ValueError("iteration exploded")

    class _Boom:
        def contribute_middlewares(self, app_store, ctx):
            return _ExplodingIterable()

    registry = ExtensionRegistry()
    with registry.attributed_to("bad:install"):
        registry.middlewares(_Boom())
    with registry.attributed_to("good:install"):
        registry.middlewares(_contributor(MiddlewarePlacement(_Probe("ok"), Placement.TOOL_VISIBLE)))

    result, _, diagnostics = inject_middlewares(_stack(), _ANCHORS, AgentScope.LEAD, _ctx(), registry.build())

    assert "ok" in _tags(result)
    assert any(d.source == "bad:install" and "iteration exploded" in d.message for d in diagnostics)


def test_malformed_placement_is_skipped_without_losing_other_extensions():
    class _Malformed:
        def contribute_middlewares(self, app_store, ctx):
            return (object(),)

    registry = ExtensionRegistry()
    with registry.attributed_to("bad:install"):
        registry.middlewares(_Malformed())
    with registry.attributed_to("good:install"):
        registry.middlewares(_contributor(MiddlewarePlacement(_Probe("ok"), Placement.TOOL_VISIBLE)))

    result, _, diagnostics = inject_middlewares(_stack(), _ANCHORS, AgentScope.LEAD, _ctx(), registry.build())

    assert "ok" in _tags(result)
    assert any(d.source == "bad:install" and "MiddlewarePlacement" in d.message for d in diagnostics)


def test_non_middleware_contribution_is_skipped():
    result, _, diagnostics = inject_middlewares(
        _stack(),
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(MiddlewarePlacement(object(), Placement.TOOL_VISIBLE)),
    )

    assert len(result) == len(_stack())
    assert any("AgentMiddleware" in diagnostic.message for diagnostic in diagnostics)


def test_wrapper_construction_failure_is_isolated_to_one_contribution():
    class _BadName(AgentMiddleware):
        @property
        def name(self):
            raise ValueError("name exploded")

    result, _, diagnostics = inject_middlewares(
        _stack(),
        _ANCHORS,
        AgentScope.LEAD,
        _ctx(),
        _extensions(
            MiddlewarePlacement(_BadName(), Placement.TOOL_VISIBLE),
            MiddlewarePlacement(_Probe("ok"), Placement.TOOL_VISIBLE),
        ),
    )

    assert "ok" in _tags(result)
    assert any("name exploded" in diagnostic.message for diagnostic in diagnostics)
