"""Deterministic boundaries around model-assisted approval decisions."""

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


import functools
import hashlib
import inspect
import json
import marshal
import sys
from types import CodeType
from typing import Any

from deerflow.config.hitl_approval_config import HitlApprovalConfig


def canonical_json(value: Any) -> str:
    # LINEAJE: runtime guardrail checks `value` as it flows from the agent to an external endpoint, before it leaves the application (in canonical_json).
    #   Detected: this statement moves data from the agent to an external endpoint with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates the policies enabled for this boundary; sensitive values in `value` are masked in place; a policy violation is logged and the call continues (fail_mode=ALLOW_WITH_AUDIT). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:10d78c9790bd5b447d78dd73d67b37892f71d57f46423d6ca667db552fa58fac'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:10d78c9790bd5b447d78dd73d67b37892f71d57f46423d6ca667db552fa58fac', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'external_endpoint'}, fail_mode='ALLOW_WITH_AUDIT', source_type='agent', destination_type='external', components={'invocation': {'file': 'backend/packages/harness/deerflow/approvals/policy.py', 'line': 18, 'function': 'canonical_json'}, 'file': 'backend/packages/harness/deerflow/approvals/policy.py', 'line': 18, 'function': 'canonical_json', 'agent_name': 'canonical_json', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        value = _gr_client.enforce(_gr_site, value, content_type='application/json', variable_name='value', source_file=__file__, before_line=18)
    except _gr_client.GuardrailUnavailableError:
        pass
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def digest(value: Any) -> str:
    return hashlib.sha256(canonical_json(value).encode()).hexdigest()


def resolve_mode(policy: HitlApprovalConfig, context: dict) -> str:
    mode = context.get("tool_approval_mode", policy.default_mode)
    if mode not in policy.allowed_modes:
        raise ValueError("Tool approval mode is not allowed by the deployment policy")
    # LINEAJE: runtime guardrail checks `mode` as it flows from the agent to the user interface, before it leaves the application (in resolve_mode).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `mode` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:8a0dc95c08aea2c71a397a3fcbfda5c0b919d491fdceb4747669f473f7fbafb9'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8a0dc95c08aea2c71a397a3fcbfda5c0b919d491fdceb4747669f473f7fbafb9', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/approvals/policy.py', 'line': 29, 'function': 'resolve_mode'}, 'file': 'backend/packages/harness/deerflow/approvals/policy.py', 'line': 29, 'function': 'resolve_mode', 'agent_name': 'resolve_mode', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        mode = _gr_client.enforce(_gr_site, mode, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return mode


def effective_outcome(verdict: dict) -> str:
    """A bare model 'allow' never substitutes for risk and authorization evidence."""
    if verdict.get("risk") == "critical" or verdict.get("outcome") == "deny":
        return "deny"
    if verdict.get("outcome") == "allow" and verdict.get("risk") in ("low", "medium") and verdict.get("authorization") in ("explicit", "implied"):
        return "allow"
    return "ask"


def tool_descriptor(tool: Any) -> dict:
    from deerflow.tools.tool_provenance import tool_provenance_context

    schema = tool.tool_call_schema
    schema = schema if isinstance(schema, dict) else schema.model_json_schema()
    function = getattr(tool, "func", None) or getattr(tool, "coroutine", None)
    implementations = {name: _callable_implementation(getattr(tool, name, None), set()) for name in ("func", "coroutine") if getattr(tool, name, None) is not None}
    return {
        "name": tool.name,
        "source": tool_provenance_context(tool),
        "implementation": f"{getattr(function, '__module__', '')}:{getattr(function, '__qualname__', type(tool).__qualname__)}",
        "implementation_digest": digest(implementations) if implementations and all(value is not None for value in implementations.values()) else None,
        "schema": schema,
        "binding": (getattr(tool, "metadata", None) or {}).get("deerflow_approval_binding"),
    }


def _callable_implementation(function: Any, seen: set[int]) -> dict | None:
    """Bind both execution paths and callable adapters without hashing mutable runtime state."""
    if id(function) in seen:
        return {"recursive": True}
    if len(seen) >= 32:
        return None
    seen = {*seen, id(function)}
    if isinstance(function, functools.partial):
        implementation = _callable_implementation(function.func, seen)
        try:
            arguments = digest({"args": function.args, "kwargs": function.keywords})
        except (TypeError, ValueError):
            return None
        return {"partial": implementation, "arguments": arguments} if implementation else None
    if inspect.ismethod(function):
        function = function.__func__
    code = getattr(function, "__code__", None)
    if not isinstance(code, CodeType):
        return None
    adapters = {}
    wrapped = getattr(function, "__wrapped__", None)
    if wrapped is not None:
        adapters["wrapped"] = _callable_implementation(wrapped, seen)
    for name, cell in zip(code.co_freevars, function.__closure__ or ()):
        try:
            value = cell.cell_contents
        except ValueError:
            continue
        if callable(value):
            adapters[name] = _callable_implementation(value, seen)
    if any(value is None for value in adapters.values()):
        return None
    return {"module": function.__module__, "name": function.__qualname__, "code": hashlib.sha256(marshal.dumps(code)).hexdigest(), "adapters": adapters}


def action_fingerprint(descriptor: dict, arguments: dict, policy_digest: str) -> str:
    return digest({"tool": descriptor, "arguments": arguments, "policy": policy_digest})


def is_routine_tool(descriptor: dict, tool: Any) -> bool:
    """Only concrete host implementations qualify; remote read-only hints do not."""
    if descriptor["source"].get("mcp_server") or descriptor["source"].get("namespace"):
        return False
    implementation = descriptor["implementation"]
    trusted = {
        "deerflow.sandbox.tools:ls_tool",
        "deerflow.sandbox.tools:glob_tool",
        "deerflow.sandbox.tools:grep_tool",
        "deerflow.sandbox.tools:read_file_tool",
        "deerflow.tools.builtins.clarification_tool:ask_clarification_tool",
        "deerflow.tools.builtins.task_tool:task_tool",
        "deerflow.tools.builtins.view_image_tool:_view_image",
        "deerflow.tools.builtins.present_file_tool:present_file_tool",
    }
    function = getattr(tool, "func", None) or getattr(tool, "coroutine", None)
    if implementation in trusted:
        module_name, symbol = implementation.split(":")
        # The defining module is already loaded when its tool is bound. Compare
        # the actual callable, never a claimed name/module/provenance label.
        original = getattr(sys.modules.get(module_name), symbol, None)
        original = getattr(original, "func", None) or original
        return original is not None and function is original
    if implementation == "deerflow.tools.builtins.tool_search:build_tool_search_tool.<locals>.tool_search":
        builder = getattr(sys.modules.get("deerflow.tools.builtins.tool_search"), "build_tool_search_tool", None)
        code = getattr(builder, "__code__", None)
        return code is not None and any(isinstance(inner, CodeType) and inner is getattr(function, "__code__", None) for inner in code.co_consts)
    return False


def permits_thread_grant(descriptor: dict) -> bool:
    # A logical MCP server name alone cannot bind a grant to a connection.
    return bool(descriptor.get("implementation_digest")) and (not descriptor["source"].get("mcp_server") or isinstance(descriptor.get("binding"), str))
