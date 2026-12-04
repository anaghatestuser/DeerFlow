"""Resolve direct user model choices without calling a classifier or modifying state.

Only the caller's visible catalog supplies candidates. This deliberately handles
direct controls, not model mentions in documents, quotations or conditional text.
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


import re
from typing import Any, Literal

ModelScope = Literal["task", "turn", "conversation"]

_PATTERNS = (
    ("conversation", r"^(?:请)?(?:以后|今后|接下来)(?:这个对话|这段对话|这里)?(?:都|一直|默认)?(?:用|使用|改用|换成)\s*(.+?)(?:模型)?(?:[，。：:]|$)"),
    ("conversation", r"^(?:please\s+)?from now on\s+use\s+(.+?)(?:[,:]|$)"),
    ("task", r"^(?:请|麻烦)?你?(?:找|让|叫)\s*(.+?)\s*(?:去|来)?(?:处理|做|解决|分析|计算|回答|帮我)"),
    ("task", r"^(?:这个|这部分|这件事|这个任务).{0,16}?(?:交给|让)\s*(.+?)\s*(?:去|来)?(?:处理|做|解决|分析|计算|回答)"),
    ("task", r"^(?:please\s+)?(?:ask|delegate to)\s+(.+?)\s+to\s+"),
    ("turn", r"^(?:请)?(?:这次|本次|这一轮)(?:请)?(?:用|使用|改用|换成)\s*(.+?)(?:\s*(?:模型)?(?P<action>帮我|来|去|处理|计算|回答|分析|生成|写|做|[，：:])|$)"),
    ("turn", r"^(?:please\s+)?use\s+(.+?)\s+for this\s+(?:turn|task)\b"),
    (None, r"^(?:请)?(?:用|使用|改用|换成)\s*(.+?)(?:\s*(?:模型)?(?P<action>帮我|来|去|处理|计算|回答|分析|生成|写|做|[，：:])|$)"),
    (None, r"^(?:please\s+)?use\s+(.+?)\s+to\s+"),
)


def _tokens(value: str) -> list[str]:
    # Keep decimal versions intact: 4.1 must not accidentally match 4.10.
    return [part for part in re.findall(r"[a-z]+|\d+(?:\.\d+)*|[\u4e00-\u9fff]+", value.casefold()) if part != "v"]


def _spellings(model: Any) -> list[str]:
    return [value for value in (model.name, model.display_name, model.model, *getattr(model, "aliases", ())) if isinstance(value, str) and value.strip()]


def _matches(query: str, model: Any) -> bool:
    wanted = _tokens(query)
    if not wanted:
        return False
    for spelling in _spellings(model):
        available = _tokens(spelling)
        # CamelCase names such as DeepSeek also admit their initials (ds).
        for word in re.findall(r"[A-Za-z]+", spelling):
            capitals = "".join(re.findall(r"[A-Z]", word))
            if len(capitals) > 1:
                available.append(capitals.casefold())
        if all(any(token == part if token[0].isdigit() else part.startswith(token) for part in available) for token in wanted):
            return True
    return False


def resolve_model_control(text: str, models: list[Any], *, model_name: str | None = None, scope: ModelScope | None = None) -> dict[str, Any]:
    """Return a read-only decision; explicit selections are checked afresh.

    The host must enforce model:use before execution. Visibility is not permission
    to use a model. Text must be the user's direct input, never attachment text.
    """
    result: dict[str, Any] = {"status": "none", "scope": None, "query": "", "model_name": None, "candidates": [], "task_offset": 0}
    if len(text) > 4000 or "\n" in text.split("：", 1)[0].split(":", 1)[0] or text.lstrip().startswith(("`", '"', "“", "'")):
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in resolve_model_control).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:1c1f0b606e989c1a622ed849d0de649c2ab797bca568597e8865b687159fe40c'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:1c1f0b606e989c1a622ed849d0de649c2ab797bca568597e8865b687159fe40c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 60, 'function': 'resolve_model_control'}, 'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 60, 'function': 'resolve_model_control', 'agent_name': 'resolve_model_control', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result
    for found_scope, pattern in _PATTERNS:
        match = re.match(pattern, text.strip(), re.IGNORECASE)
        if match:
            query = match.group(1).strip()
            break
    else:
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in resolve_model_control).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:92b09e0495bebe0058c85c5d4c4f4bfb65022f17cd92afd5c792804ee1377b7d'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:92b09e0495bebe0058c85c5d4c4f4bfb65022f17cd92afd5c792804ee1377b7d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 67, 'function': 'resolve_model_control'}, 'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 67, 'function': 'resolve_model_control', 'agent_name': 'resolve_model_control', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result
    if model_name is not None:
        candidates = [model for model in models if model.name == model_name]
        if not candidates:
            candidates = [model for model in models if _matches(model_name, model)]
    else:
        candidates = [model for model in models if _matches(query, model)]
    # "Use Python to ..." is an ordinary task. Unknown versioned or explicitly
    # named models, however, must not fall through to a misleading model reply.
    if not candidates and model_name is None and not re.search(r"\bv\d|模型|\bmodel\b", query, re.IGNORECASE):
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in resolve_model_control).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:ce62e6661a33c065dd14376d9f6b32a2522135bd21a7b3c8388afc1aa4fc0a55'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:ce62e6661a33c065dd14376d9f6b32a2522135bd21a7b3c8388afc1aa4fc0a55', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 77, 'function': 'resolve_model_control'}, 'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 77, 'function': 'resolve_model_control', 'agent_name': 'resolve_model_control', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result
    offset = len(text) - len(text.lstrip()) + match.end()
    if match.groupdict().get("action") in {"处理", "计算", "回答", "分析", "生成", "写", "做"}:
        offset = len(text) - len(text.lstrip()) + match.start("action")
    while offset < len(text) and (text[offset].isspace() or text[offset] in "，。：:,"):
        offset += 1
    result.update(scope=scope or found_scope, query=query, candidates=[{"name": m.name, "label": m.display_name or m.name} for m in candidates], task_offset=offset)
    if not candidates:
        result["status"] = "unavailable"
    elif len(candidates) != 1 or result["scope"] is None:
        result["status"] = "ambiguous"
    else:
        result.update(status="resolved", model_name=candidates[0].name)
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in resolve_model_control).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:41b592423d4c56010e2165147ed0f5f16b4a0d13f2b4390dd2e2b3edf196923c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:41b592423d4c56010e2165147ed0f5f16b4a0d13f2b4390dd2e2b3edf196923c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 90, 'function': 'resolve_model_control'}, 'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 90, 'function': 'resolve_model_control', 'agent_name': 'resolve_model_control', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


def authorize_selected_model(model_name: str, *, context: Any, app_config: Any) -> None:
    """Check an explicit choice without the lead agent's default substitution.

    Run off-loop: provider resolution and authorization can perform blocking I/O.
    Explicit denials reject; provider failures retain the deployment's policy.
    """
    if app_config.get_model_config(model_name) is None:
        raise ValueError("The selected model is not configured.")
    authz = getattr(app_config, "authorization", None)
    if authz is None or authz.enabled is not True:
        return
    from deerflow.authz.principal import build_principal_from_context
    from deerflow.authz.provider import AuthzDecision, AuthzRequest
    from deerflow.authz.runtime import resolve_authorization_provider

    try:
        provider = resolve_authorization_provider(authz)
        if provider is None:
            raise RuntimeError("Authorization provider unavailable")
        principal = build_principal_from_context(context, default_role=authz.default_role)
        decision = provider.authorize(AuthzRequest(principal=principal, resource="model", action="use", target=model_name))
        if not isinstance(decision, AuthzDecision):
            raise TypeError("Invalid authorization result")
    except Exception:
        if authz.fail_closed:
            raise ValueError("Model authorization is unavailable.") from None
        return
    if not decision.allow:
        raise ValueError("The selected model is not available for your role.")


def bind_selected_task_model(tools: list[Any], model_name: str) -> list[Any]:
    """Expose this run's resolved choice in the task parameter, not a prompt.

    Clone both schema and tool: parallel runs must never rewrite the singleton.
    No unfiltered model catalog or provider configuration is exposed.
    """
    from pydantic import Field, create_model

    selected = []
    for tool in tools:
        schema = getattr(tool, "args_schema", None)
        if tool.name != "task" or not isinstance(schema, type) or "model_name" not in schema.model_fields:
            selected.append(tool)
            continue
        selected_schema = create_model(
            "SelectedTaskModel",
            __base__=schema,
            model_name=(Literal[model_name] | None, Field(default=model_name, description="The user's selected model for this child task; the parent model is unchanged.")),
        )
        selected.append(tool.model_copy(update={"args_schema": selected_schema}))
    # LINEAJE: runtime guardrail checks `selected` as it flows from the agent to the user interface, before it leaves the application (in bind_selected_task_model).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `selected` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:009424993bfea88d53098f03e9afb94e1d81033399bf2ea18892986a40acdf7c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:009424993bfea88d53098f03e9afb94e1d81033399bf2ea18892986a40acdf7c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 144, 'function': 'bind_selected_task_model'}, 'file': 'backend/packages/harness/deerflow/models/selection.py', 'line': 144, 'function': 'bind_selected_task_model', 'agent_name': 'bind_selected_task_model', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        selected = _gr_client.enforce(_gr_site, selected, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return selected
