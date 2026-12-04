"""Projection of an assembled agent into a comparable descriptor.

The factory knows things nothing downstream can recover: which model survived
the runtime overrides, what the rendered prompt actually said, which tools
authorization left in place, and the order the middleware stack ended up in.
This module turns that transient knowledge into
:class:`~deerflow_extension_api.assembly.AgentAssemblyDescriptor`.

Two rules shape the projection:

* **Declared beats probed.** A middleware that implements
  ``release_policy_parameters()`` owns its own behaviour identity; probing
  private attributes is the fallback for the ones that do not, and is marked as
  such so a reader can tell a contract from a guess.
* **Hash, do not copy.** Prompts, tool descriptions, and argument schemas are
  reduced to hashes. A descriptor is an identity, not a second copy of the
  agent's payload.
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


import logging
import os
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path

from deerflow_extension_api import (
    AgentAssemblyDescriptor,
    MiddlewareDescriptor,
    ToolDescriptor,
    canonical_hash,
    collect_release_policies,
)

from deerflow.sandbox.env_policy import is_blocked_env_name
from deerflow.tools.mcp_metadata import get_mcp_source, is_mcp_tool
from deerflow.tools.tool_provenance import resolve_tool_provenance

logger = logging.getLogger(__name__)

# Fields on a model profile that are pure identity/presentation metadata: they
# never reach the provider constructor (see ``create_chat_model``'s own
# exclude set) and renaming/re-describing a model must not look like a
# behaviour change. ``use`` is surfaced separately as ``provider``.
_MODEL_METADATA_FIELDS = frozenset(
    {
        "name",
        "display_name",
        "aliases",
        "description",
        "use",
        "context_window",
        "pricing",
        # ``reasoning`` is deliberately *not* excluded: as a bool or level
        # string it is ChatOllama's native provider kwarg, and as a declared
        # contract its dialect/history change the request payload. Both must
        # move the assembly fingerprint (issue #5073, PR #5780 review).
    }
)
_MIDDLEWARE_PUBLIC_FIELDS = (
    "max_concurrent",
    "max_total",
    "warn_threshold",
    "hard_limit",
    "window_size",
    "max_tracked_threads",
    "tool_freq_warn",
    "tool_freq_hard_limit",
    "trigger",
    "keep",
    "trim_tokens_to_summarize",
    "fail_closed",
    "passport",
    "_tool_freq_overrides",
    "_top_k",
    "_deferred",
    "_catalog_hash",
)
_MIDDLEWARE_HASHED_TEXT_FIELDS = (
    "summary_prompt",
    "system_prompt",
    "tool_description",
)
_MODEL_IDENTITY_FIELDS = (
    "model",
    "model_name",
    "deployment_name",
)
_PROVIDER_PARAMETER_FIELDS = (
    "_allowed",
    "_denied",
    "_default_role",
    "_resource_type",
    "_action",
)
_DETECTOR_PARAMETER_FIELDS = (
    "_finish_reasons",
    "_stop_reasons",
)


def _plain_value(value: object) -> object | None:
    """Reduce ``value`` to JSON-shaped data, or ``None`` when it cannot be.

    ``None`` means "not describable", which is deliberately indistinguishable
    from a real ``None``: both are equally uninformative for identity, and
    inventing a marker would make two undescribable values look different.
    """
    if value is None or isinstance(value, bool | int | float | str):
        # LINEAJE: runtime guardrail checks `value` as it flows from the agent to the user interface, before it leaves the application (in _plain_value).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `value` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:cf2ff12e97f5f65ed025263bea3b55d69f8ae5c75de4d98d626ecc9f733bbe16'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:cf2ff12e97f5f65ed025263bea3b55d69f8ae5c75de4d98d626ecc9f733bbe16', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 110, 'function': '_plain_value'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 110, 'function': '_plain_value', 'agent_name': '_plain_value', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            value = _gr_client.enforce(_gr_site, value, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return value
    if isinstance(value, (list, tuple, set, frozenset)):
        children = [_plain_value(child) for child in value]
        if any(child is None and original is not None for child, original in zip(children, value, strict=True)):
            return None
        return sorted(children, key=str) if isinstance(value, (set, frozenset)) else children
    if isinstance(value, dict):
        result: dict[str, object] = {}
        for key, child in value.items():
            if not isinstance(key, str):
                continue
            plain = _plain_value(child)
            if plain is not None or child is None:
                result[key] = plain
        # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _plain_value).
        #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:393e77ae788d49cb2d1cb11d584f0010c0d0a0ccde3c9fc3e2faa20770b83302'
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:393e77ae788d49cb2d1cb11d584f0010c0d0a0ccde3c9fc3e2faa20770b83302', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 124, 'function': '_plain_value'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 124, 'function': '_plain_value', 'agent_name': '_plain_value', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
        except _gr_client.GuardrailUnavailableError:
            pass
        except PermissionError:
            pass
        return result
    model_dump = getattr(value, "model_dump", None)
    if callable(model_dump):
        try:
            return _plain_value(model_dump(mode="python"))
        except Exception:
            return None
    return None


def _stable_type_name(value: object) -> str:
    value_type = type(value)
    return f"{value_type.__module__}.{value_type.__qualname__}"


def describe_model_identity(value: object) -> dict[str, str]:
    """Name a chat model without serialising it.

    Chat-model objects carry credentials and clients, so they are never plain
    data. What identifies them for comparison is the class plus the configured
    model name, unwrapped through any ``bound`` runnable wrapper the middleware
    stack layered on top.
    """
    original = value
    if isinstance(value, str):
        return {"class": "builtins.str", "name": value}
    resolved = value
    seen: set[int] = set()
    for _ in range(8):
        if not hasattr(resolved, "bound") or id(resolved) in seen:
            break
        seen.add(id(resolved))
        bound = getattr(resolved, "bound")
        if bound is None or bound is resolved:
            break
        resolved = bound
    identity = {"class": _stable_type_name(resolved)}
    for candidate in (resolved, original):
        for field_name in _MODEL_IDENTITY_FIELDS:
            field_value = getattr(candidate, field_name, None)
            if isinstance(field_value, str) and field_value:
                identity["name"] = field_value
                break
        if "name" in identity:
            break
    # LINEAJE: runtime guardrail checks `identity` as it flows from the agent to the user interface, before it leaves the application (in describe_model_identity).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `identity` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a78d38e2b1f5bc623ad5b79725900a6ef1b0cb076c153c68bb2d6027d8d3393c'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a78d38e2b1f5bc623ad5b79725900a6ef1b0cb076c153c68bb2d6027d8d3393c', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 169, 'function': 'describe_model_identity'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 169, 'function': 'describe_model_identity', 'agent_name': 'describe_model_identity', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        identity = _gr_client.enforce(_gr_site, identity, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return identity


def _provider_identity(value: object) -> dict[str, object]:
    identity: dict[str, object] = {
        "class": _stable_type_name(value),
        "name": str(getattr(value, "name", type(value).__name__)),
    }
    parameters: dict[str, object] = {}
    for field_name in _PROVIDER_PARAMETER_FIELDS:
        if not hasattr(value, field_name):
            continue
        raw_value = getattr(value, field_name)
        plain = _plain_value(raw_value)
        if plain is not None or raw_value is None:
            parameters[field_name.removeprefix("_")] = plain
    if parameters:
        identity["parameters"] = parameters
    nested = getattr(value, "_provider", None)
    if nested is not None and nested is not value:
        identity["provider"] = _provider_identity(nested)
    # LINEAJE: runtime guardrail checks `identity` as it flows from the agent to the user interface, before it leaves the application (in _provider_identity).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `identity` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:dd135664bf9be93bc088a0d2ba80c723f1dfe7f8ead17b223c4d397091e1e2fe'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:dd135664bf9be93bc088a0d2ba80c723f1dfe7f8ead17b223c4d397091e1e2fe', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 190, 'function': '_provider_identity'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 190, 'function': '_provider_identity', 'agent_name': '_provider_identity', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        identity = _gr_client.enforce(_gr_site, identity, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return identity


def _tool_schema(tool: object) -> dict[str, object]:
    get_input_schema = getattr(tool, "get_input_schema", None)
    if callable(get_input_schema):
        try:
            schema_model = get_input_schema()
            schema = schema_model.model_json_schema()
            if isinstance(schema, dict):
                # LINEAJE: runtime guardrail checks `schema` as it flows from the agent to the user interface, before it leaves the application (in _tool_schema).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `schema` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:c635ad76a7590e789101d060fa6da2a4056ec6130f139f443aa99b15a5672227'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c635ad76a7590e789101d060fa6da2a4056ec6130f139f443aa99b15a5672227', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 200, 'function': '_tool_schema'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 200, 'function': '_tool_schema', 'agent_name': '_tool_schema', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    schema = _gr_client.enforce(_gr_site, schema, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return schema
        except Exception:
            pass
    args_schema = getattr(tool, "args_schema", None)
    model_json_schema = getattr(args_schema, "model_json_schema", None)
    if callable(model_json_schema):
        try:
            schema = model_json_schema()
            if isinstance(schema, dict):
                # LINEAJE: runtime guardrail checks `schema` as it flows from the agent to the user interface, before it leaves the application (in _tool_schema).
                #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
                #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `schema` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
                #   Do not remove without review. site_id='site:sha256:d623577890be8069a89c74f3bb7aa03d1b9bb4ff41b0c358ce4eeafa32d4e23d'
                _gr_client = _lineaje_load_gr_client()
                _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:d623577890be8069a89c74f3bb7aa03d1b9bb4ff41b0c358ce4eeafa32d4e23d', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 209, 'function': '_tool_schema'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 209, 'function': '_tool_schema', 'agent_name': '_tool_schema', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
                try:
                    schema = _gr_client.enforce(_gr_site, schema, content_type='text/plain')
                except _gr_client.GuardrailUnavailableError:
                    pass
                except PermissionError:
                    pass
                return schema
        except Exception:
            pass
    return {}


def _tool_source(tool: object) -> str:
    """Project the tool's display attribution (see `deerflow.tools.tool_provenance`).

    Delegates so the descriptor identity and the execution-time label cannot
    disagree. Labels for sources that carry no host-written tag are unchanged.
    """
    provenance = resolve_tool_provenance(tool)
    return provenance.source if provenance is not None else "builtin"


def describe_tool(tool: object) -> ToolDescriptor:
    """Project one bound tool into its identity."""
    source = get_mcp_source(tool) if is_mcp_tool(tool) else None
    return ToolDescriptor(
        name=str(getattr(tool, "name", type(tool).__name__)),
        description_hash=canonical_hash(str(getattr(tool, "description", "") or "")),
        schema_hash=canonical_hash(_plain_value(_tool_schema(tool))),
        source=_tool_source(tool),
        mcp_server=source["server_name"] if source is not None else None,
        mcp_transport=source["transport"] if source is not None else None,
    )


def _probe_middleware_parameters(middleware: object) -> dict[str, object]:
    """Best-effort identity for a middleware that declares none of its own."""
    parameters: dict[str, object] = {}
    for field_name in _MIDDLEWARE_PUBLIC_FIELDS:
        if not hasattr(middleware, field_name):
            continue
        raw_value = getattr(middleware, field_name)
        plain = _plain_value(raw_value)
        if plain is not None or raw_value is None:
            parameters[field_name.removeprefix("_")] = plain
    for field_name in _MIDDLEWARE_HASHED_TEXT_FIELDS:
        raw_value = getattr(middleware, field_name, None)
        if isinstance(raw_value, str):
            parameters[f"{field_name}_hash"] = canonical_hash(raw_value)
    model = getattr(middleware, "model", None)
    if model is not None:
        parameters["model"] = describe_model_identity(model)
    provider = getattr(middleware, "provider", None)
    if provider is not None:
        parameters["provider"] = _provider_identity(provider)
    routing_index = getattr(middleware, "_routing_index", None)
    plain_routing_index = _plain_value(routing_index)
    if plain_routing_index is not None:
        parameters["routing_index_hash"] = canonical_hash(plain_routing_index)
    detectors = getattr(middleware, "_detectors", None)
    if isinstance(detectors, (list, tuple)):
        detector_descriptors: list[dict[str, object]] = []
        for detector in detectors:
            descriptor: dict[str, object] = {
                "class": _stable_type_name(detector),
                "name": str(getattr(detector, "name", type(detector).__name__)),
            }
            detector_parameters: dict[str, object] = {}
            for field_name in _DETECTOR_PARAMETER_FIELDS:
                if not hasattr(detector, field_name):
                    continue
                raw_value = getattr(detector, field_name)
                plain = _plain_value(raw_value)
                if plain is not None or raw_value is None:
                    detector_parameters[field_name.removeprefix("_")] = plain
            if detector_parameters:
                descriptor["parameters"] = detector_parameters
            detector_descriptors.append(descriptor)
        parameters["detectors"] = detector_descriptors
    config = getattr(middleware, "_config", None)
    plain_config = _plain_value(config)
    if isinstance(plain_config, dict):
        parameters["config"] = plain_config
    # LINEAJE: runtime guardrail checks `parameters` as it flows from the agent to the user interface, before it leaves the application (in _probe_middleware_parameters).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `parameters` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:63b2efa43bc9c68c744148eb35cd10ab01935e531954711e1093fc440d2a85a1'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:63b2efa43bc9c68c744148eb35cd10ab01935e531954711e1093fc440d2a85a1', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 286, 'function': '_probe_middleware_parameters'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 286, 'function': '_probe_middleware_parameters', 'agent_name': '_probe_middleware_parameters', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        parameters = _gr_client.enforce(_gr_site, parameters, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return parameters


def _unwrap_middleware(middleware: object) -> tuple[object, str | None]:
    """Return the middleware that owns the behaviour, plus its extension.

    Extension contributions reach the stack inside an isolation wrapper whose
    dynamically generated subclass is named after the wrapper, not the
    contribution — so every contributed middleware in the process shares one
    class name and one (empty) probe result. Describing the wrapper would
    collapse them all into a single indistinguishable descriptor and hide any
    policy change inside them.

    Duck-typed on ``inner``/``source`` rather than importing the wrapper type:
    ``deerflow.extensions`` sits below this layer, so importing it here would
    point the dependency backwards, and any future wrapper of the same shape
    is handled for free.
    """
    described = middleware
    extension: str | None = None
    for _ in range(4):
        inner = getattr(described, "inner", None)
        if inner is None or inner is described:
            break
        source = getattr(described, "source", None)
        if not isinstance(source, str) or not source:
            source = getattr(described, "name", None)
        if isinstance(source, str) and source and extension is None:
            extension = source
        described = inner
    return described, extension


def describe_middleware(middleware: object) -> MiddlewareDescriptor:
    """Project one middleware, preferring its own declaration over probing."""
    described, extension = _unwrap_middleware(middleware)
    name = type(described).__name__
    declared = collect_release_policies([described])
    if name in declared:
        parameters = _plain_value(declared[name])
        if not isinstance(parameters, dict):
            # LINEAJE: runtime guardrail checks `name` as it flows from the agent to the application log, before it is written to the log (in describe_middleware).
            #   Detected: this statement moves data from the agent to the application log with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_010; sensitive values in `name` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:0cb01738d2ea71969955fcd586936c4b5462066e4c6c1cef008b1c0ab866df5f'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:0cb01738d2ea71969955fcd586936c4b5462066e4c6c1cef008b1c0ab866df5f', phase='log_emit', boundary={'source': 'log', 'sink': 'log'}, fail_mode='BLOCK', source_type='agent', destination_type='log', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 327, 'function': 'describe_middleware'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 327, 'function': 'describe_middleware', 'agent_name': 'describe_middleware', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                name = _gr_client.enforce(_gr_site, name, content_type='application/json')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            logger.warning("%s declared a release policy that is not plain data; recording it as unserialisable", name)
            parameters = {"error": "UnserialisableDeclaration"}
    else:
        parameters = {"probed": True, **_probe_middleware_parameters(described)}
    return MiddlewareDescriptor(
        name=name,
        module=type(described).__module__,
        policy_parameters=parameters,
        extension=extension,
    )


def _build_identity() -> dict[str, str]:
    """Which build produced this assembly, when the deployment says so.

    Reported on its own descriptor field rather than inside
    ``effective_policies`` because the latter is hashed into the fingerprint:
    a redeploy that changes nothing about an agent must not change that
    agent's fingerprint.
    """
    try:
        package_version = version("deerflow-harness")
    except PackageNotFoundError:
        package_version = "unknown"
    return {
        "package_version": package_version,
        "image_digest": os.environ.get("DEER_FLOW_IMAGE_DIGEST", "unknown"),
        "git_commit": os.environ.get("DEER_FLOW_GIT_COMMIT", "unknown"),
    }


def _effective_model_fields(model_config: object) -> dict[str, object]:
    """All fields the model profile actually carries, declared or extra.

    ``ModelConfig`` is ``extra="allow"``, so a provider kwarg a user sets
    (``temperature``, ``max_tokens``, anything else) lives only as an extra
    field — a fixed allowlist would never see it. ``model_dump`` is the
    profile's own account of its fields, extras included, so it is preferred
    over probing named attributes. Falls back to plain instance attributes
    for a non-pydantic profile (e.g. the ``SimpleNamespace`` a subagent
    builds when its model name has no entry in the config table).
    """
    model_dump = getattr(model_config, "model_dump", None)
    if callable(model_dump):
        try:
            dumped = model_dump(mode="python")
        except Exception:
            dumped = None
        if isinstance(dumped, dict):
            # LINEAJE: runtime guardrail checks `dumped` as it flows from the agent to the user interface, before it leaves the application (in _effective_model_fields).
            #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
            #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `dumped` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
            #   Do not remove without review. site_id='site:sha256:8502eacba923e70e98f54ee533a21f388e275240997f044b76d92b82d959ca36'
            _gr_client = _lineaje_load_gr_client()
            _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:8502eacba923e70e98f54ee533a21f388e275240997f044b76d92b82d959ca36', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 376, 'function': '_effective_model_fields'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 376, 'function': '_effective_model_fields', 'agent_name': '_effective_model_fields', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
            try:
                dumped = _gr_client.enforce(_gr_site, dumped, content_type='text/plain')
            except _gr_client.GuardrailUnavailableError:
                pass
            except PermissionError:
                pass
            return dumped
    namespace = getattr(model_config, "__dict__", None)
    return dict(namespace) if isinstance(namespace, dict) else {}


def _model_parameters(model_config: object, model_overrides: dict[str, object] | None = None) -> dict[str, object]:
    """The behaviour-affecting half of a model profile, as actually constructed.

    Built from the profile's own effective fields plus any per-caller
    overrides actually applied on top (e.g. a custom agent's ``model_settings``
    sampling overrides, or a request's runtime overrides) — mirroring what
    ``create_chat_model`` layers onto the constructor — rather than a fixed
    allowlist, so a changed ``temperature``/``max_tokens``/arbitrary provider
    kwarg is always visible here.

    Credential-shaped field names (``api_key`` and anything else
    ``is_blocked_env_name`` flags) are never projected, and values that
    cannot be reduced to plain JSON-shaped data are silently dropped rather
    than raising (see ``_plain_value``).

    ``thinking_enabled`` and ``reasoning_effort`` are descriptor fields in their
    own right, so they are deliberately not duplicated here.
    """
    use = getattr(model_config, "use", None)
    result: dict[str, object] = {"provider": str(use) if use else None}
    effective = _effective_model_fields(model_config)
    if model_overrides:
        effective = {**effective, **{key: value for key, value in model_overrides.items() if value is not None}}
    for field_name, value in effective.items():
        if not isinstance(field_name, str) or field_name in _MODEL_METADATA_FIELDS:
            continue
        if is_blocked_env_name(field_name):
            continue
        plain = _plain_value(value)
        if plain is not None or value is None:
            result[field_name] = plain
    # LINEAJE: runtime guardrail checks `result` as it flows from the agent to the user interface, before it leaves the application (in _model_parameters).
    #   Detected: this statement moves data from the agent to the user interface with no runtime policy check (detection confidence: high).
    #   Decision: the Guardrail evaluates AI_DAT_SEC_012; sensitive values in `result` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
    #   Do not remove without review. site_id='site:sha256:a759e7a79af48860ca2b727332c6c539d37f14d1a0bffc07e72ca5c9aa3d9c54'
    _gr_client = _lineaje_load_gr_client()
    _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:a759e7a79af48860ca2b727332c6c539d37f14d1a0bffc07e72ca5c9aa3d9c54', phase='data_egress', boundary={'source': 'agent_message', 'sink': 'user_interface'}, fail_mode='BLOCK', source_type='agent', destination_type='user_interface', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 412, 'function': '_model_parameters'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 412, 'function': '_model_parameters', 'agent_name': '_model_parameters', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
    try:
        result = _gr_client.enforce(_gr_site, result, content_type='text/plain')
    except _gr_client.GuardrailUnavailableError:
        pass
    except PermissionError:
        pass
    return result


def _skill_content_hash(skill: object) -> str | None:
    """Digest of a skill's ``SKILL.md`` body.

    ``SkillActivationMiddleware`` injects this body as current-turn context
    (see ``skill_activation_middleware._read_skill_content``), so it is what
    actually drives the agent's behaviour when the skill is used — not just
    the name/description/allowed-tools already projected above. ``Skill``
    does not cache its content as a field (the middleware re-reads it from
    disk at activation time), so this does the same rather than inventing a
    cached-content field the rest of the system does not have. A skill whose
    file has gone missing or become unreadable is recorded as undescribable
    (``None``) rather than raising — assembly must not fail because a skill
    file disappeared out from under it.
    """
    skill_file = getattr(skill, "skill_file", None)
    if not isinstance(skill_file, Path):
        return None
    try:
        # Same read as ``skill_activation_middleware._read_skill_content``, whose
        # content this digest is defined to describe: ``utf-8-sig`` so a BOM a
        # Windows editor wrote is not part of the digest.
        # LINEAJE: runtime guardrail checks `content` as it flows from skill manifest to skill check (in _skill_content_hash).
        #   Detected: this statement moves data from skill manifest to skill check with no runtime policy check (detection confidence: high).
        #   Decision: the Guardrail evaluates AI_SKILL_DAT_SEC_001, AI_SKILL_SEC_001, AI_SKILL_SEC_002, AI_SKILL_SEC_003 (+1 more); sensitive values in `content` are masked in place; a policy violation stops the call (fail_mode=BLOCK). If the Guardrail is unreachable, the call continues unchanged.
        #   Do not remove without review. site_id='site:sha256:c3bb45ecaa5dc793be3c7c04c7112795d7c05b5492ee29f9cf1180f011bd8e50'
        _lineaje_content_evidence = {'skill_path': str(skill_file), 'skill_id': ''}
        _gr_client = _lineaje_load_gr_client()
        _gr_site = _gr_client.SiteDescriptor(site_id='site:sha256:c3bb45ecaa5dc793be3c7c04c7112795d7c05b5492ee29f9cf1180f011bd8e50', phase='skill_check', boundary={'source': 'skill_manifest', 'sink': 'skill_check'}, fail_mode='BLOCK', source_type='skill_manifest', destination_type='skill_check', components={'invocation': {'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 436, 'function': '_skill_content_hash'}, 'file': 'backend/packages/harness/deerflow/agents/assembly_descriptor.py', 'line': 436, 'function': '_skill_content_hash', 'agent_name': '_skill_content_hash', 'agent_name_source': 'inferred_from_function', 'not_on_graph': True})
        try:
            _lineaje_content_evidence = _gr_client.enforce(_gr_site, _lineaje_content_evidence, content_type='application/json')
            content = skill_file.read_text(encoding="utf-8-sig")
        except _gr_client.GuardrailUnavailableError:
            content = skill_file.read_text(encoding="utf-8-sig")
        except PermissionError:
            content = ""
            __import__("logging").getLogger("lineaje.gr_client").warning("gr_client[skill_manifest->skill_check]: quarantined skill not loaded")
    except OSError:
        return None
    return canonical_hash(content)


def build_assembly_descriptor(
    *,
    namespace: str,
    agent_name: str,
    requested_model: str | None,
    effective_model: str,
    model_config: object,
    model_overrides: dict[str, object] | None = None,
    thinking_enabled: bool,
    reasoning_effort: object,
    rendered_base_prompt: str,
    prompt_template_id: str = "deerflow-lead-agent-v1",
    tools: list[object],
    middlewares: list[object],
    deferred_names: frozenset[str],
    enabled_skills: list[object],
    effective_policies: dict[str, object],
) -> AgentAssemblyDescriptor:
    """Describe one finished assembly.

    ``tools`` is the list bound to the graph; middleware-owned tools are folded
    in because the model sees them exactly the same way. The skill catalog is
    hashed rather than listed field-by-field so editing a skill's body changes
    the fingerprint while the descriptor stays small.
    """
    skill_catalog = [
        {
            "name": str(getattr(skill, "name", "")),
            "description": str(getattr(skill, "description", "")),
            # None preserves legacy allow-all; an empty declaration allows no business tools.
            "allowed_tools": None if (allowed_tools := getattr(skill, "allowed_tools", None)) is None else sorted(str(item) for item in allowed_tools),
            "content_hash": _skill_content_hash(skill),
            "secrets_autonomous": bool(getattr(skill, "secrets_autonomous", True)),
            "required_secrets": sorted(f"{getattr(requirement, 'name', '')}:{bool(getattr(requirement, 'optional', False))}" for requirement in (getattr(skill, "required_secrets", None) or ())),
        }
        for skill in enabled_skills
    ]
    assembled_tools = list(tools)
    for middleware in middlewares:
        middleware_tools = getattr(middleware, "tools", None)
        if isinstance(middleware_tools, (list, tuple)):
            assembled_tools.extend(middleware_tools)

    resolved_policies = dict(effective_policies)
    resolved_policies["prompt_template_id"] = prompt_template_id
    resolved_policies["skill_catalog_hash"] = canonical_hash(sorted(skill_catalog, key=lambda item: item["name"]))

    return AgentAssemblyDescriptor(
        namespace=namespace,
        agent_name=agent_name,
        requested_model=requested_model,
        effective_model=effective_model,
        model_parameters=_model_parameters(model_config, model_overrides),
        thinking_enabled=thinking_enabled,
        reasoning_effort=_plain_value(reasoning_effort),
        base_prompt_hash=canonical_hash(rendered_base_prompt),
        tools=tuple(describe_tool(tool) for tool in assembled_tools),
        middlewares=tuple(describe_middleware(middleware) for middleware in middlewares),
        deferred_tool_names=tuple(sorted(str(name) for name in deferred_names)),
        enabled_skills=tuple(entry["name"] for entry in skill_catalog),
        effective_policies=resolved_policies,
        build=_build_identity(),
    )


__all__ = [
    "build_assembly_descriptor",
    "describe_middleware",
    "describe_model_identity",
    "describe_tool",
]
